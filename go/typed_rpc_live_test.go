// Live two-node coverage for the typed nRPC surface the docs pages show
// (web/src/content/docs/guides/nrpc.md and guides/discover-and-invoke.md):
// NewTypedMeshRpc, TypedServe, TypedCall, TypedCallService,
// TypedServeStreaming + TypedResponseSink, TypedCallStreaming,
// TypedCallClientStream and TypedCallDuplex.
//
// Each test drives the same argument shapes the page's Go fence uses,
// over a real handshaken pair (meshHandshakePair), and asserts the
// decoded payloads — not just a nil error.

package net

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The request / reply shapes from the nrpc.md page (`EchoArgs` /
// `EchoReply`), with the same JSON tags.
type docEchoArgs struct {
	Message string `json:"message"`
}

type docEchoReply struct {
	Echoed     string `json:"echoed"`
	ReceivedAt uint64 `json:"received_at"`
}

type docTokenArgs struct {
	Tokens []string `json:"tokens"`
}

type docChunk struct {
	Seq  int    `json:"seq"`
	Data []byte `json:"data"`
}

type docUploadReceipt struct {
	Chunks int   `json:"chunks"`
	Bytes  int   `json:"bytes"`
	Seqs   []int `json:"seqs"`
}

type docChatMsg struct {
	From string `json:"from"`
	Text string `json:"text"`
}

// typedRpcPair builds the page's `raw, _ := net.NewMeshRpc(node); rpc :=
// net.NewTypedMeshRpc(raw)` on both nodes of a handshaken pair. `a` is the
// caller, `b` the provider.
func typedRpcPair(t *testing.T) (a, b *MeshNode, rpcA, rpcB *TypedMeshRpc) {
	t.Helper()
	a, b, cleanup := meshHandshakePair(t)
	t.Cleanup(cleanup)
	rawA, err := NewMeshRpc(a)
	if err != nil {
		t.Fatalf("NewMeshRpc(a): %v", err)
	}
	t.Cleanup(rawA.Close)
	rawB, err := NewMeshRpc(b)
	if err != nil {
		t.Fatalf("NewMeshRpc(b): %v", err)
	}
	t.Cleanup(rawB.Close)
	rpcA = NewTypedMeshRpc(rawA)
	rpcB = NewTypedMeshRpc(rawB)
	if rpcA.Raw() != rawA || rpcB.Raw() != rawB {
		t.Fatal("NewTypedMeshRpc must wrap the raw *MeshRpc it was given")
	}
	return a, b, rpcA, rpcB
}

// pollUntil re-runs `check` until it reports done or `timeout` passes. Every
// iteration that is not done runs `nudge` (if non-nil) first — used to
// re-announce, so a dropped announcement does not stall the test for a whole
// re-announce window.
func pollUntil(t *testing.T, timeout time.Duration, what string, nudge func(), check func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for {
		done, detail := check()
		if done {
			return
		}
		last = detail
		if time.Now().After(deadline) {
			t.Fatalf("%s: not reached within %v (last: %s)", what, timeout, last)
		}
		if nudge != nil {
			nudge()
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitForServiceRoute waits until `caller`'s local capability index lists
// `provider` for `service` (the `nrpc:<service>` tag), re-announcing from
// the provider so its tag reaches the caller's fold.
func waitForServiceRoute(t *testing.T, rpcCaller *TypedMeshRpc, provider *MeshNode, service string) {
	t.Helper()
	pollUntil(t, 30*time.Second, "service route for "+service,
		func() { _ = provider.AnnounceCapabilities(CapabilitySet{}) },
		func() (bool, string) {
			nodes, err := rpcCaller.Raw().FindServiceNodes(service)
			if err != nil {
				return false, err.Error()
			}
			return slices.Contains(nodes, provider.NodeID()), fmt.Sprintf("nodes=%#x", nodes)
		})
}

// nrpc.md "Unary": TypedServe on the provider, the direct TypedCall from
// discover-and-invoke.md (target node id first, deadline in the ctx).
func TestTypedRpcLive_TypedServeAndDirectTypedCall(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)

	var served atomic.Int32
	handle, err := TypedServe[docEchoArgs, docEchoReply](rpcB, "demo.echo",
		func(args docEchoArgs) (docEchoReply, error) {
			served.Add(1)
			return docEchoReply{
				Echoed:     args.Message,
				ReceivedAt: uint64(time.Now().UnixMilli()),
			}, nil
		},
	)
	if err != nil {
		t.Fatalf("TypedServe: %v", err)
	}
	defer handle.Close()

	before := uint64(time.Now().UnixMilli())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reply, err := TypedCall[docEchoArgs, docEchoReply](
		ctx, rpcA, b.NodeID(), "demo.echo", docEchoArgs{Message: "hello"},
	)
	if err != nil {
		t.Fatalf("TypedCall: %v", err)
	}
	if reply.Echoed != "hello" {
		t.Fatalf("reply.Echoed = %q, want %q", reply.Echoed, "hello")
	}
	if reply.ReceivedAt < before || reply.ReceivedAt > uint64(time.Now().UnixMilli()) {
		t.Fatalf("reply.ReceivedAt = %d, want a server timestamp within the call window (>= %d)", reply.ReceivedAt, before)
	}
	if n := served.Load(); n != 1 {
		t.Fatalf("handler ran %d times, want 1", n)
	}

	// After Close the service is gone: the direct call no longer reaches a
	// handler.
	handle.Close()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	if _, err := TypedCall[docEchoArgs, docEchoReply](
		ctx2, rpcA, b.NodeID(), "demo.echo", docEchoArgs{Message: "late"},
	); err == nil {
		t.Fatal("TypedCall after handle.Close() succeeded; want an error")
	}
	if n := served.Load(); n != 1 {
		t.Fatalf("handler ran %d times after Close, want still 1", n)
	}
}

// nrpc.md: the call-by-service form consults the local capability index.
// The provider's serve registers `nrpc:demo.echo`; once that tag reaches the
// caller's fold, TypedCallService routes to it without a node id.
func TestTypedRpcLive_TypedCallServiceRoutesByName(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)

	// Before anything serves it, the by-name call has no route.
	ctx0, cancel0 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel0()
	_, err := TypedCallService[docEchoArgs, docEchoReply](
		ctx0, rpcA, "demo.echo", docEchoArgs{Message: "nobody"},
	)
	var rpcErr *RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Kind != RpcKindNoRoute {
		t.Fatalf("TypedCallService with no provider = %v, want *RpcError{Kind: no_route}", err)
	}

	handle, err := TypedServe[docEchoArgs, docEchoReply](rpcB, "demo.echo",
		func(args docEchoArgs) (docEchoReply, error) {
			return docEchoReply{Echoed: args.Message, ReceivedAt: 1}, nil
		},
	)
	if err != nil {
		t.Fatalf("TypedServe: %v", err)
	}
	defer handle.Close()
	waitForServiceRoute(t, rpcA, b, "demo.echo")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reply, err := TypedCallService[docEchoArgs, docEchoReply](
		ctx, rpcA, "demo.echo", docEchoArgs{Message: "hello"},
	)
	if err != nil {
		t.Fatalf("TypedCallService: %v", err)
	}
	if reply.Echoed != "hello" || reply.ReceivedAt != 1 {
		t.Fatalf("reply = %+v, want {Echoed:hello ReceivedAt:1}", reply)
	}
}

// nrpc.md "Server-streaming": TypedServeStreaming pushes one chunk per token
// through *TypedResponseSink; TypedCallStreaming drains them in order and
// ends with ok=false on the clean terminal.
func TestTypedRpcLive_ServerStreamingTokens(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)

	handle, err := TypedServeStreaming[docTokenArgs, string](rpcB, "tokens.generate",
		func(args docTokenArgs, sink *TypedResponseSink[string]) error {
			for _, token := range args.Tokens {
				if err := sink.Send(token); err != nil { // push one chunk
					return err
				}
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("TypedServeStreaming: %v", err)
	}
	defer handle.Close()

	want := []string{"The", " quick", " brown", " fox", "."}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stream, err := TypedCallStreaming[docTokenArgs, string](
		ctx, rpcA, b.NodeID(), "tokens.generate", docTokenArgs{Tokens: want}, StreamOptions{},
	)
	if err != nil {
		t.Fatalf("TypedCallStreaming: %v", err)
	}
	defer stream.Close()

	var got []string
	for {
		token, ok, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv after %d tokens: %v", len(got), err)
		}
		if !ok {
			break
		}
		got = append(got, token)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("streamed tokens = %q, want %q (same count, same order)", got, want)
	}
	// Drained: further Recv stays at the clean end.
	if _, ok, err := stream.Recv(); ok || err != nil {
		t.Fatalf("Recv after EOF = ok=%v err=%v, want ok=false err=nil", ok, err)
	}
}

// nrpc.md "Client-streaming": TypedCallClientStream sends N typed chunks,
// Finish half-closes and returns the one terminal response.
func TestTypedRpcLive_ClientStreamUpload(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)

	handle, err := TypedServeClientStream[docChunk, docUploadReceipt](rpcB, "upload",
		func(upload *TypedRequestStream[docChunk]) (docUploadReceipt, error) {
			var r docUploadReceipt
			for {
				chunk, ok, err := upload.Recv()
				if err != nil {
					return r, err
				}
				if !ok {
					return r, nil
				}
				r.Chunks++
				r.Bytes += len(chunk.Data)
				r.Seqs = append(r.Seqs, chunk.Seq)
			}
		},
	)
	if err != nil {
		t.Fatalf("TypedServeClientStream: %v", err)
	}
	defer handle.Close()

	fileChunks := []docChunk{
		{Seq: 1, Data: []byte("alpha")},
		{Seq: 2, Data: []byte("bravo!")},
		{Seq: 3, Data: []byte("c")},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	call, err := TypedCallClientStream[docChunk, docUploadReceipt](
		ctx, rpcA, b.NodeID(), "upload", ClientStreamOptions{},
	)
	if err != nil {
		t.Fatalf("TypedCallClientStream: %v", err)
	}
	defer call.Close()
	for _, chunk := range fileChunks {
		if err := call.Send(chunk); err != nil {
			t.Fatalf("Send(seq %d): %v", chunk.Seq, err)
		}
	}
	receipt, err := call.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if receipt.Chunks != 3 || receipt.Bytes != 12 || !slices.Equal(receipt.Seqs, []int{1, 2, 3}) {
		t.Fatalf("receipt = %+v, want {Chunks:3 Bytes:12 Seqs:[1 2 3]}", receipt)
	}
}

// nrpc.md "Duplex": TypedCallDuplex, Split into sink + stream, a goroutine
// sends then Finish()es while the caller drains the replies.
func TestTypedRpcLive_DuplexChat(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)

	handle, err := TypedServeDuplex[docChatMsg, docChatMsg](rpcB, "chat",
		func(in *TypedRequestStream[docChatMsg], out *TypedResponseSink[docChatMsg]) error {
			for {
				msg, ok, err := in.Recv()
				if err != nil || !ok {
					return err
				}
				if err := out.Send(docChatMsg{From: "server", Text: strings.ToUpper(msg.Text)}); err != nil {
					return err
				}
			}
		},
	)
	if err != nil {
		t.Fatalf("TypedServeDuplex: %v", err)
	}
	defer handle.Close()

	outgoing := []docChatMsg{
		{From: "client", Text: "hi"},
		{From: "client", Text: "how are you"},
		{From: "client", Text: "bye"},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	call, err := TypedCallDuplex[docChatMsg, docChatMsg](
		ctx, rpcA, b.NodeID(), "chat", DuplexOptions{},
	)
	if err != nil {
		t.Fatalf("TypedCallDuplex: %v", err)
	}
	sink, stream, err := call.Split()
	if err != nil {
		t.Fatalf("Split: %v", err)
	}
	defer sink.Close()
	defer stream.Close()

	sendErr := make(chan error, 1)
	go func() {
		for _, msg := range outgoing {
			if err := sink.Send(msg); err != nil {
				sendErr <- err
				return
			}
		}
		sendErr <- sink.Finish()
	}()

	var got []docChatMsg
	for {
		incoming, ok, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv after %d replies: %v", len(got), err)
		}
		if !ok {
			break
		}
		got = append(got, incoming)
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("sender goroutine: %v", err)
	}
	want := []docChatMsg{
		{From: "server", Text: "HI"},
		{From: "server", Text: "HOW ARE YOU"},
		{From: "server", Text: "BYE"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("duplex replies = %+v, want %+v", got, want)
	}
}

// nrpc.md "Cancellation": cancelling the ctx of an in-flight TypedCall
// returns context.Canceled ("errc <- err // context.Canceled once cancel()
// has fired").
func TestTypedRpcLive_TypedCallCtxCancelReturnsContextCanceled(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)

	release := make(chan struct{})
	defer close(release)
	entered := make(chan struct{}, 1)
	handle, err := TypedServe[docEchoArgs, docEchoReply](rpcB, "expensive.op",
		func(args docEchoArgs) (docEchoReply, error) {
			entered <- struct{}{}
			<-release
			return docEchoReply{Echoed: args.Message}, nil
		},
	)
	if err != nil {
		t.Fatalf("TypedServe: %v", err)
	}
	defer handle.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		_, err := TypedCall[docEchoArgs, docEchoReply](
			ctx, rpcA, b.NodeID(), "expensive.op", docEchoArgs{Message: "x"},
		)
		errc <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the server handler never started")
	}
	cancel()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TypedCall after cancel() = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("TypedCall did not return after cancel()")
	}
}

// Bug audit 2026-11-14 GRPC-04: the streaming and duplex bridges built
// RpcHandlerError::Internal from a handler error directly, so an AppError
// lost its application status (the unary bridge already parsed it).
func TestTypedRpcLive_StreamingHandlersKeepAppErrorStatus(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)
	raw := rpcB.Raw()

	sh, err := raw.ServeStreaming("apperr.stream", func(_ []byte, _ *ResponseSinkSend) error {
		return AppError(0x8002, []byte("rejected"))
	})
	if err != nil {
		t.Fatalf("ServeStreaming: %v", err)
	}
	defer sh.Close()
	dh, err := raw.ServeDuplex("apperr.duplex", func(_ *RequestStreamRecv, _ *ResponseSinkSend) error {
		return AppError(0x8002, []byte("rejected"))
	})
	if err != nil {
		t.Fatalf("ServeDuplex: %v", err)
	}
	defer dh.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	wantStatus := func(shape string, err error) {
		t.Helper()
		var rpcErr *RpcError
		if !errors.As(err, &rpcErr) || rpcErr.Status == nil || *rpcErr.Status != 0x8002 {
			t.Fatalf("%s: err = %v, want a server_error with status 0x8002", shape, err)
		}
	}

	stream, err := rpcA.Raw().CallStreaming(ctx, b.NodeID(), "apperr.stream", []byte("x"), StreamOptions{})
	if err != nil {
		t.Fatalf("CallStreaming: %v", err)
	}
	defer stream.Close()
	_, err = stream.Recv()
	wantStatus("streaming", err)

	call, err := rpcA.Raw().CallDuplex(ctx, b.NodeID(), "apperr.duplex", DuplexOptions{})
	if err != nil {
		t.Fatalf("CallDuplex: %v", err)
	}
	defer call.Close()
	if err := call.Send([]byte("go")); err != nil {
		t.Fatalf("duplex Send: %v", err)
	}
	if err := call.FinishSending(); err != nil {
		t.Fatalf("duplex FinishSending: %v", err)
	}
	_, err = call.Recv()
	wantStatus("duplex", err)
}

// Bug audit 2026-11-14 GRPC-05: a struct-typed TypedServeStreaming endpoint
// answered a malformed request with `nrpc:bad_request: ...`, a prefix the
// native classifier does not know, so the caller saw Internal rather than
// NrpcTypedBadRequest.
func TestTypedRpcLive_TypedStreamingDecodeFailureIsBadRequest(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)
	h, err := TypedServeStreaming[docTokenArgs, string](rpcB, "badreq.stream",
		func(docTokenArgs, *TypedResponseSink[string]) error { return nil })
	if err != nil {
		t.Fatalf("TypedServeStreaming: %v", err)
	}
	defer h.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stream, err := rpcA.Raw().CallStreaming(ctx, b.NodeID(), "badreq.stream", []byte("{not json"), StreamOptions{})
	if err != nil {
		t.Fatalf("CallStreaming: %v", err)
	}
	defer stream.Close()
	_, err = stream.Recv()
	var rpcErr *RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Status == nil || *rpcErr.Status != NrpcTypedBadRequest {
		t.Fatalf("err = %v, want a server_error with status NrpcTypedBadRequest", err)
	}
}

// Bug audit 2026-11-14 GRPC-06: a positive HandlerTimeout under a
// millisecond truncated to 0, which selects the native 60 s default, so a
// slow handler ran to completion instead of being cut off.
func TestTypedRpcLive_SubMillisecondHandlerTimeoutIsHonoured(t *testing.T) {
	_, b, rpcA, rpcB := typedRpcPair(t)
	h, err := rpcB.Raw().ServeWithOptions("subms.timeout", func(req []byte) ([]byte, error) {
		time.Sleep(500 * time.Millisecond)
		return req, nil
	}, ServeOptions{HandlerTimeout: 500 * time.Microsecond})
	if err != nil {
		t.Fatalf("ServeWithOptions: %v", err)
	}
	defer h.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	body, err := rpcA.Raw().Call(ctx, b.NodeID(), "subms.timeout", []byte("x"))
	if err == nil {
		t.Fatalf("Call = %q, want the handler cut off by its sub-millisecond timeout", body)
	}
	if !strings.Contains(err.Error(), "did not respond within 1") {
		t.Fatalf("err = %v, want the 1 ms handler-timeout error", err)
	}
	if got := serveTimeoutMs(500 * time.Microsecond); got != 1 {
		t.Fatalf("serveTimeoutMs(500µs) = %d, want 1", got)
	}
}
