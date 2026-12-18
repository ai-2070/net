// Optional validation of nRPC bodies against a described service, through
// the Go binding (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 8). The checks are
// the Rust core's; these tests drive them over a real handshaken pair.

package net

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	validatedRequest = `{"type":"object","properties":{"text":{"type":"string"}},"required":["text"],"additionalProperties":false}`
	validatedReply   = `{"type":"object","properties":{"summary":{"type":"string"}},"required":["summary"]}`
	validatedTick    = `{"type":"object","properties":{"seq":{"type":"integer"}},"required":["seq"]}`
)

type looseRequest struct {
	Text any    `json:"text"`
	Mode string `json:"mode,omitempty"`
}

type looseReply struct {
	Summary string `json:"summary,omitempty"`
	Digest  string `json:"digest,omitempty"`
}

type tickRequest struct {
	Count int `json:"count"`
	BadAt int `json:"bad_at"`
}

type tick struct {
	Seq  *int `json:"seq,omitempty"`
	Oops *int `json:"oops,omitempty"`
}

// summarizeLoose echoes `text` as `summary`; the text "break" returns a
// reply its own schema rejects. It counts its runs.
func summarizeLoose(runs *atomic.Int32) TypedHandler[looseRequest, looseReply] {
	return func(req looseRequest) (looseReply, error) {
		runs.Add(1)
		if req.Text == "break" {
			return looseReply{Digest: "not declared"}, nil
		}
		text, _ := req.Text.(string)
		return looseReply{Summary: text}, nil
	}
}

// emitTicks sends `count` ticks; item `bad_at` breaks the item schema.
func emitTicks(req tickRequest, sink *TypedResponseSink[tick]) error {
	for seq := 0; seq < req.Count; seq++ {
		n := seq
		item := tick{Seq: &n}
		if seq == req.BadAt {
			item = tick{Oops: &n}
		}
		_ = sink.Send(item)
		time.Sleep(2 * time.Millisecond)
	}
	return nil
}

func wantViolation(t *testing.T, err error, provider, request bool) {
	t.Helper()
	violation := SchemaViolationOf(err)
	if violation == nil {
		t.Fatalf("err = %v, want a schema violation", err)
	}
	if violation.Provider != provider || violation.Request != request {
		t.Fatalf("violation = %+v, want provider=%v request=%v", violation, provider, request)
	}
	if violation.Detail == "" {
		t.Fatalf("violation has no detail: %v", err)
	}
}

func TestServiceValidationLive_AProviderChecksCallsAgainstItsDescription(t *testing.T) {
	_, provider, callerRpc, providerRpc := typedRpcPair(t)
	ctx := context.Background()

	description, err := providerRpc.Raw().DescribeService("summarize", ServiceDescriptor{
		InputSchema: validatedRequest, OutputSchema: validatedReply, Codec: "json",
	})
	if err != nil {
		t.Fatalf("DescribeService: %v", err)
	}
	defer description.Close()
	var runs atomic.Int32
	serving, err := TypedServeWithOptions(providerRpc, "summarize", summarizeLoose(&runs),
		ServeOptions{CheckRequests: true, CheckReplies: true})
	if err != nil {
		t.Fatalf("TypedServeWithOptions: %v", err)
	}
	defer serving.Close()

	call := func(req looseRequest) (looseReply, error) {
		return TypedCall[looseRequest, looseReply](ctx, callerRpc, provider.NodeID(), "summarize", req)
	}

	// A request the schema rejects: the handler does not run.
	_, err = call(looseRequest{Text: 7})
	wantViolation(t, err, true, true)
	if runs.Load() != 0 {
		t.Fatalf("the handler ran %d time(s) on a refused request", runs.Load())
	}
	var rpcErr *RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Status == nil || *rpcErr.Status != NrpcSchemaRequestRejected {
		t.Fatalf("err = %v, want status 0x8002", err)
	}

	// A reply that breaks the provider's own schema is never a success.
	_, err = call(looseRequest{Text: "break"})
	wantViolation(t, err, true, false)
	if !errors.As(err, &rpcErr) || rpcErr.Status == nil || *rpcErr.Status != NrpcSchemaReplyInvalid {
		t.Fatalf("err = %v, want status 0x8003", err)
	}

	reply, err := call(looseRequest{Text: "net"})
	if err != nil || reply.Summary != "net" {
		t.Fatalf("reply = %+v, %v", reply, err)
	}
}

func TestServiceValidation_AProviderRefusesChecksItCannotRun(t *testing.T) {
	_, _, _, providerRpc := typedRpcPair(t)
	var runs atomic.Int32
	serve := func(opts ServeOptions) (*ServeHandle, error) {
		return TypedServeWithOptions(providerRpc, "summarize", summarizeLoose(&runs), opts)
	}

	// Not described at all.
	if _, err := serve(ServeOptions{CheckReplies: true}); err == nil || !strings.Contains(err.Error(), "is not described") {
		t.Fatalf("err = %v, want it to say the service is not described", err)
	}
	// A reply schema only: request checks have nothing to check against.
	description, err := providerRpc.Raw().DescribeService("summarize", ServiceDescriptor{OutputSchema: validatedReply})
	if err != nil {
		t.Fatalf("DescribeService: %v", err)
	}
	defer description.Close()
	if _, err := serve(ServeOptions{CheckRequests: true, CheckReplies: true}); err == nil || !strings.Contains(err.Error(), "declares no request schema") {
		t.Fatalf("err = %v, want it to name the missing request schema", err)
	}
	// The name is still free, and the checks it can run are accepted.
	serving, err := serve(ServeOptions{CheckReplies: true})
	if err != nil {
		t.Fatalf("reply checks have a schema: %v", err)
	}
	serving.Close()
}

// The check flags are honored or refused on every serve call that takes
// ServeOptions. Client-streaming and duplex handlers are not checked, so
// asking is an error and registers nothing: a registration that took the
// flags and checked nothing would look validated to whoever wrote it.
func TestServiceValidation_ServeShapesThatCannotCheckRefuseTheFlags(t *testing.T) {
	_, _, _, providerRpc := typedRpcPair(t)
	raw := providerRpc.Raw()
	clientStream := func(_ *RequestStreamRecv) ([]byte, error) { return nil, nil }
	duplex := func(_ *RequestStreamRecv, _ *ResponseSinkSend) error { return nil }

	for _, opts := range []ServeOptions{
		{CheckRequests: true},
		{CheckReplies: true},
		{CheckRequests: true, CheckReplies: true},
	} {
		if _, err := raw.ServeClientStreamWithOptions("upload", clientStream, opts); !errors.Is(err, ErrChecksNotSupported) {
			t.Fatalf("ServeClientStream %+v: err = %v, want ErrChecksNotSupported", opts, err)
		}
		if _, err := raw.ServeDuplexWithOptions("chat", duplex, opts); !errors.Is(err, ErrChecksNotSupported) {
			t.Fatalf("ServeDuplex %+v: err = %v, want ErrChecksNotSupported", opts, err)
		}
	}

	// Nothing was registered by the refusals, and without the flags both
	// shapes serve as before.
	upload, err := raw.ServeClientStreamWithOptions("upload", clientStream, ServeOptions{})
	if err != nil {
		t.Fatalf("ServeClientStream without checks: %v", err)
	}
	upload.Close()
	chat, err := raw.ServeDuplexWithOptions("chat", duplex, ServeOptions{})
	if err != nil {
		t.Fatalf("ServeDuplex without checks: %v", err)
	}
	chat.Close()
}

func TestServiceValidationLive_ACallerChecksItsRequestAndTheReply(t *testing.T) {
	_, provider, callerRpc, providerRpc := typedRpcPair(t)
	ctx := context.Background()

	// This provider checks nothing: every verdict below is the caller's.
	descriptor := ServiceDescriptor{InputSchema: validatedRequest, OutputSchema: validatedReply, Codec: "json"}
	description, err := providerRpc.Raw().DescribeService("summarize", descriptor)
	if err != nil {
		t.Fatalf("DescribeService: %v", err)
	}
	defer description.Close()
	var runs atomic.Int32
	serving, err := TypedServe(providerRpc, "summarize", summarizeLoose(&runs))
	if err != nil {
		t.Fatalf("TypedServe: %v", err)
	}
	defer serving.Close()
	waitForDescription(t, callerRpc, provider, "summarize",
		func(s AnnouncedService) bool { return s.InputSchema != "" && s.Whole })

	// Compiled once, from what the provider announced.
	validator, err := callerRpc.Raw().ServiceValidator(provider.NodeID(), "summarize")
	if err != nil {
		t.Fatalf("ServiceValidator: %v", err)
	}
	defer validator.Close()
	if validator.Service() != "summarize" || !validator.ChecksRequests() || !validator.ChecksReplies() {
		t.Fatalf("validator = %q requests=%v replies=%v", validator.Service(), validator.ChecksRequests(), validator.ChecksReplies())
	}
	call := func(req looseRequest, requests, replies bool) (looseReply, error) {
		return TypedCallValidated[looseRequest, looseReply](ctx, callerRpc, provider.NodeID(), "summarize", req,
			CallValidation{Validator: validator, Requests: requests, Replies: replies})
	}

	// Its own request: refused here, nothing sent.
	_, err = call(looseRequest{Text: 7}, true, true)
	wantViolation(t, err, false, true)
	if runs.Load() != 0 {
		t.Fatal("a refused request was sent")
	}
	var rpcErr *RpcError
	if !errors.As(err, &rpcErr) || rpcErr.Kind != RpcKindCodecEncode {
		t.Fatalf("err = %v, want kind codec_encode", err)
	}

	// The reply: the provider answered with something it did not declare.
	_, err = call(looseRequest{Text: "break"}, true, true)
	wantViolation(t, err, false, false)
	if !errors.As(err, &rpcErr) || rpcErr.Kind != RpcKindCodecDecode {
		t.Fatalf("err = %v, want kind codec_decode", err)
	}

	reply, err := call(looseRequest{Text: "net"}, true, true)
	if err != nil || reply.Summary != "net" {
		t.Fatalf("reply = %+v, %v", reply, err)
	}
	// Each check is its own switch.
	if reply, err := call(looseRequest{Text: "break"}, true, false); err != nil || reply.Digest != "not declared" {
		t.Fatalf("with reply checks off: %+v, %v", reply, err)
	}
	if reply, err := call(looseRequest{Text: "net", Mode: "x"}, false, true); err != nil || reply.Summary != "net" {
		t.Fatalf("with request checks off: %+v, %v", reply, err)
	}
	// The routed call honors the same option.
	_, err = TypedCallServiceValidated[looseRequest, looseReply](ctx, callerRpc, "summarize", looseRequest{Text: 7},
		CallValidation{Validator: validator, Requests: true})
	wantViolation(t, err, false, true)
}

func TestServiceValidation_AValidatorIsBuiltFromADescription(t *testing.T) {
	validator, err := CompileServiceValidator("summarize", ServiceDescriptor{OutputSchema: validatedReply})
	if err != nil {
		t.Fatalf("CompileServiceValidator: %v", err)
	}
	if validator.ChecksRequests() || !validator.ChecksReplies() {
		t.Fatalf("requests=%v replies=%v", validator.ChecksRequests(), validator.ChecksReplies())
	}
	if err := validator.CheckReply([]byte(`{"summary":"s"}`)); err != nil {
		t.Fatalf("a matching reply: %v", err)
	}
	wantViolation(t, validator.CheckReply([]byte(`{"digest":"d"}`)), false, false)
	// Not JSON matches no schema.
	if err := validator.CheckReply([]byte("not json")); err == nil || !strings.Contains(err.Error(), "not JSON") {
		t.Fatalf("err = %v", err)
	}
	// No request schema: every request passes.
	if err := validator.CheckRequest([]byte(`[1,2]`)); err != nil {
		t.Fatalf("no request schema is held: %v", err)
	}
	// Asking for a check it cannot run is refused before sending.
	if err := (CallValidation{Validator: validator, Requests: true}).ready(); err == nil {
		t.Fatal("a request check with no request schema was accepted")
	}
	validator.Close()
	validator.Close() // idempotent
	if err := validator.CheckReply([]byte(`{}`)); err == nil {
		t.Fatal("a closed validator checked a body")
	}

	// Only JSON bodies can be checked.
	if _, err := CompileServiceValidator("svc", ServiceDescriptor{OutputSchema: validatedReply, Codec: "postcard"}); err == nil || !strings.Contains(err.Error(), "postcard") {
		t.Fatalf("err = %v", err)
	}
	// A schema may only refer to itself: nothing is ever fetched.
	if _, err := CompileServiceValidator("svc", ServiceDescriptor{OutputSchema: `{"$ref":"https://example.com/reply.json"}`}); err == nil {
		t.Fatal("a schema that refers outside itself was compiled")
	}
}

func TestServiceValidation_AnApplicationsOwnStatusIsNotAViolation(t *testing.T) {
	status := NrpcSchemaRequestRejected
	own := &RpcError{Kind: RpcKindServerError, Message: "status=0x8002 message=out of stock", Status: &status}
	if SchemaViolationOf(own) != nil {
		t.Fatal("an application's own 0x8002 read as a violation")
	}
	// The marker has to agree with the status.
	crossed := &RpcError{Kind: RpcKindServerError, Message: "status=0x8002 message=net-schema-violation:reply: x", Status: &status}
	if SchemaViolationOf(crossed) != nil {
		t.Fatal("a marker for the other direction read as a violation")
	}
	if SchemaViolationOf(&RpcError{Kind: RpcKindTimeout, Message: "elapsed_ms=5"}) != nil {
		t.Fatal("a timeout read as a violation")
	}
	if SchemaViolationOf(errors.New("plain")) != nil {
		t.Fatal("a plain error read as a violation")
	}
}

func TestServiceValidationLive_AStreamIsCheckedItemByItem(t *testing.T) {
	_, provider, callerRpc, providerRpc := typedRpcPair(t)
	ctx := context.Background()

	description, err := providerRpc.Raw().DescribeService("ticks", ServiceDescriptor{OutputSchema: validatedTick})
	if err != nil {
		t.Fatalf("DescribeService: %v", err)
	}
	defer description.Close()
	checked, err := TypedServeStreamingWithOptions[tickRequest, tick](providerRpc, "ticks", emitTicks,
		ServeOptions{CheckReplies: true})
	if err != nil {
		t.Fatalf("TypedServeStreamingWithOptions: %v", err)
	}
	defer checked.Close()
	// The same handler with no checks, for the caller's side.
	unchecked, err := TypedServeStreaming[tickRequest, tick](providerRpc, "raw-ticks", emitTicks)
	if err != nil {
		t.Fatalf("TypedServeStreaming: %v", err)
	}
	defer unchecked.Close()

	// The provider withholds the first item its schema rejects: the two
	// before it arrive, then its verdict, then nothing.
	stream, err := TypedCallStreaming[tickRequest, tick](ctx, callerRpc, provider.NodeID(), "ticks",
		tickRequest{Count: 6, BadAt: 2}, StreamOptions{})
	if err != nil {
		t.Fatalf("TypedCallStreaming: %v", err)
	}
	for want := 0; want < 2; want++ {
		item, ok, err := stream.Recv()
		if err != nil || !ok || item.Seq == nil || *item.Seq != want {
			t.Fatalf("item %d = %+v, %v, %v", want, item, ok, err)
		}
	}
	_, ok, err := stream.Recv()
	if ok {
		t.Fatal("the broken item arrived")
	}
	wantViolation(t, err, true, false)
	stream.Close()

	// The caller gets the violation in place of the first item that fails.
	validator, err := CompileServiceValidator("ticks", ServiceDescriptor{OutputSchema: validatedTick})
	if err != nil {
		t.Fatalf("CompileServiceValidator: %v", err)
	}
	defer validator.Close()
	own, err := TypedCallStreamingValidated[tickRequest, tick](ctx, callerRpc, provider.NodeID(), "raw-ticks",
		tickRequest{Count: 50, BadAt: 2}, StreamOptions{}, CallValidation{Validator: validator, Replies: true})
	if err != nil {
		t.Fatalf("TypedCallStreamingValidated: %v", err)
	}
	defer own.Close()
	for want := 0; want < 2; want++ {
		if item, ok, err := own.Recv(); err != nil || !ok || *item.Seq != want {
			t.Fatalf("item %d = %+v, %v, %v", want, item, ok, err)
		}
	}
	_, ok, err = own.Recv()
	if ok {
		t.Fatal("the broken item was yielded")
	}
	wantViolation(t, err, false, false)
	// The first error is the last item.
	if _, ok, err := own.Recv(); ok || err != nil {
		t.Fatalf("after the violation: ok=%v err=%v", ok, err)
	}

	// Without the check the same stream is passed through as it is.
	plain, err := TypedCallStreaming[tickRequest, tick](ctx, callerRpc, provider.NodeID(), "raw-ticks",
		tickRequest{Count: 4, BadAt: 2}, StreamOptions{})
	if err != nil {
		t.Fatalf("TypedCallStreaming: %v", err)
	}
	defer plain.Close()
	count, sawBroken := 0, false
	for {
		item, ok, err := plain.Recv()
		if err != nil {
			t.Fatalf("unchecked stream: %v", err)
		}
		if !ok {
			break
		}
		count++
		sawBroken = sawBroken || item.Oops != nil
	}
	if count != 4 || !sawBroken {
		t.Fatalf("unchecked stream yielded %d item(s), broken seen: %v", count, sawBroken)
	}

	// Asking to check requests with no request schema is refused before
	// anything is sent.
	if _, err := TypedCallStreamingValidated[tickRequest, tick](ctx, callerRpc, provider.NodeID(), "raw-ticks",
		tickRequest{Count: 1}, StreamOptions{}, CallValidation{Validator: validator, Requests: true}); err == nil ||
		!strings.Contains(err.Error(), "declares no request schema") {
		t.Fatalf("err = %v", err)
	}
}
