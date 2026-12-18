// Optional validation of nRPC bodies against a described service's
// schemas.
//
// A service description is a claim: nothing checks a call against it
// unless asked. A provider asks when it registers (ServeOptions.CheckRequests
// and CheckReplies); a caller compiles a ServiceValidator once and passes it
// to the Typed*Validated calls.
//
// The checks themselves are the Rust core's. This binding carries no
// validator of its own.

package net

/*
#include <stdint.h>
#include <stdlib.h>

typedef struct MeshRpcHandle MeshRpcHandle;
typedef struct ServiceValidatorC ServiceValidatorC;

extern int net_rpc_service_validator_compile(
    const char* service_ptr, size_t service_len,
    const char* descriptor_json_ptr, size_t descriptor_json_len,
    ServiceValidatorC** out_validator,
    char** out_err
);
extern int net_rpc_service_validator_for(
    MeshRpcHandle* handle,
    uint64_t node_id,
    const char* service_ptr, size_t service_len,
    ServiceValidatorC** out_validator,
    char** out_err
);
extern uint32_t net_rpc_service_validator_directions(const ServiceValidatorC* validator);
extern int net_rpc_service_validator_check(
    const ServiceValidatorC* validator,
    int direction,
    const uint8_t* body_ptr, size_t body_len,
    char** out_err
);
extern void net_rpc_service_validator_free(ServiceValidatorC* validator);
*/
import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"unsafe"
)

const (
	checkRequest = 0 // NET_RPC_CHECK_REQUEST
	checkReply   = 1 // NET_RPC_CHECK_REPLY

	// NrpcSchemaRequestRejected is the status a checking provider answers
	// with when a request does not match its declared schema. The handler
	// did not run.
	NrpcSchemaRequestRejected uint16 = 0x8002
	// NrpcSchemaReplyInvalid is the status a checking provider answers
	// with when its own reply, or an item of its stream, does not match
	// its declared schema. The reply was withheld.
	NrpcSchemaReplyInvalid uint16 = 0x8003

	schemaViolationMarker = "net-schema-violation:"
)

// ServiceValidator is a service's schemas, compiled once, ready to check
// JSON bodies. Build one per service and keep it: from a description you
// hold (CompileServiceValidator) or from what a provider announced
// (MeshRpc.ServiceValidator). Close it when done.
//
// A body that does not match is an *RpcError of kind RpcKindCodecEncode (a
// request) or RpcKindCodecDecode (a reply): the kinds a body this side
// cannot send or accept already has. SchemaViolationOf reads it back.
type ServiceValidator struct {
	mu      sync.RWMutex
	handle  *C.ServiceValidatorC
	service string
}

func newServiceValidator(handle *C.ServiceValidatorC, service string) *ServiceValidator {
	v := &ServiceValidator{handle: handle, service: service}
	runtime.SetFinalizer(v, (*ServiceValidator).Close)
	return v
}

// CompileServiceValidator compiles the schemas `descriptor` declares for
// `service`. It fails when the description names a codec other than JSON,
// or a schema is not one the validator will run: not a JSON Schema, one
// that refers outside itself (a $ref to a URL or a file is never
// fetched), or one whose pattern needs backtracking.
func CompileServiceValidator(service string, descriptor ServiceDescriptor) (*ServiceValidator, error) {
	encoded, err := json.Marshal(descriptor)
	if err != nil {
		return nil, fmt.Errorf("compile service validator: %w", err)
	}
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	cDescriptor := stringToCBytes(string(encoded))
	defer C.free(cDescriptor.ptr)

	var handle *C.ServiceValidatorC
	var outErr *C.char
	code := C.net_rpc_service_validator_compile(
		(*C.char)(cService.ptr), cService.len,
		(*C.char)(cDescriptor.ptr), cDescriptor.len,
		&handle, &outErr,
	)
	if code != 0 {
		return nil, errors.New(readCError(outErr))
	}
	return newServiceValidator(handle, service), nil
}

// ServiceValidator compiles a validator from what `nodeID` announced about
// its `service`, to check calls to it against. Compile it once and keep it.
//
// It fails when that node is not known to announce the service, or when
// what is held of its description is not whole yet (a schema travels apart
// from the service's own entry): checking against half a description would
// pass bodies the whole one rejects.
func (r *MeshRpc) ServiceValidator(nodeID uint64, service string) (*ServiceValidator, error) {
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	var handle *C.ServiceValidatorC
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		code = C.net_rpc_service_validator_for(
			(*C.MeshRpcHandle)(unsafe.Pointer(h)),
			C.uint64_t(nodeID),
			(*C.char)(cService.ptr), cService.len,
			&handle, &outErr,
		)
	}); err != nil {
		return nil, err
	}
	if code != 0 {
		return nil, errors.New(readCError(outErr))
	}
	return newServiceValidator(handle, service), nil
}

// Service returns the service these schemas belong to.
func (v *ServiceValidator) Service() string { return v.service }

func (v *ServiceValidator) directions() uint32 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return 0
	}
	return uint32(C.net_rpc_service_validator_directions(v.handle))
}

// ChecksRequests reports whether a request schema is held.
func (v *ServiceValidator) ChecksRequests() bool { return v.directions()&1 != 0 }

// ChecksReplies reports whether a response schema is held.
func (v *ServiceValidator) ChecksReplies() bool { return v.directions()&2 != 0 }

func (v *ServiceValidator) check(direction C.int, body []byte) error {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.handle == nil {
		return errors.New("net: ServiceValidator is closed")
	}
	var ptr *C.uint8_t
	if len(body) > 0 {
		ptr = (*C.uint8_t)(unsafe.Pointer(&body[0]))
	}
	var outErr *C.char
	code := C.net_rpc_service_validator_check(v.handle, direction, ptr, C.size_t(len(body)), &outErr)
	runtime.KeepAlive(body)
	if code != 0 {
		return parseRpcError(readCError(outErr))
	}
	return nil
}

// CheckRequest checks a request body, as JSON text. With no request schema
// held, every body passes.
func (v *ServiceValidator) CheckRequest(body []byte) error { return v.check(checkRequest, body) }

// CheckReply checks a response body, or one item of a stream, as JSON
// text. With no response schema held, every body passes.
func (v *ServiceValidator) CheckReply(body []byte) error { return v.check(checkReply, body) }

// Close releases the validator. Idempotent.
func (v *ServiceValidator) Close() {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.handle == nil {
		return
	}
	runtime.SetFinalizer(v, nil)
	C.net_rpc_service_validator_free(v.handle)
	v.handle = nil
}

// SchemaViolation is a body that did not match the schema declared for it.
type SchemaViolation struct {
	// Provider is true when the node serving the call found the mismatch,
	// and false when this call's own validation did.
	Provider bool
	// Request is true when the request failed, false when the reply did.
	Request bool
	// Detail says what did not match, and where in the body.
	Detail string
}

// SchemaViolationOf returns the schema violation `err` reports, or nil when
// it is some other failure.
//
//   - Provider: the node serving the call answered with status 0x8002 (it
//     refused the request) or 0x8003 (its own reply broke its schema and
//     was withheld). This needs no validation on the call.
//   - Otherwise: this call's own CallValidation found the mismatch.
//
// The status alone is not a violation: an application may use 0x8002 for
// its own ends, so the marked message has to agree.
func SchemaViolationOf(err error) *SchemaViolation {
	var rpcErr *RpcError
	if !errors.As(err, &rpcErr) {
		return nil
	}
	message := rpcErr.Message
	provider := false
	switch rpcErr.Kind {
	case RpcKindServerError:
		// `status=0xNNNN message=<body>`
		_, body, ok := strings.Cut(message, " message=")
		if !ok || rpcErr.Status == nil {
			return nil
		}
		message, provider = body, true
	case RpcKindCodecEncode, RpcKindCodecDecode:
	default:
		return nil
	}
	rest, ok := strings.CutPrefix(message, schemaViolationMarker)
	if !ok {
		return nil
	}
	direction, detail, ok := strings.Cut(rest, ": ")
	if !ok || (direction != "request" && direction != "reply") {
		return nil
	}
	request := direction == "request"
	// The kind or the status has to agree with the direction named.
	if provider {
		want := NrpcSchemaReplyInvalid
		if request {
			want = NrpcSchemaRequestRejected
		}
		if *rpcErr.Status != want {
			return nil
		}
	} else if request != (rpcErr.Kind == RpcKindCodecEncode) {
		return nil
	}
	return &SchemaViolation{Provider: provider, Request: request, Detail: detail}
}

// CallValidation says which of a call's bodies to check, and against what.
// Each direction is switched on its own; neither is on unless you say so.
//
//   - Requests: the request is checked before it is sent. One that fails
//     is not sent.
//   - Replies: the reply is checked before it is returned. On a stream
//     every item is checked; the first that fails is returned as the error
//     in its place and the stream is cancelled.
type CallValidation struct {
	Validator *ServiceValidator
	Requests  bool
	Replies   bool
}

// ready refuses a check asked for in a direction the validator has no
// schema for, before anything is sent: passing every body would be the
// opposite of what was asked for.
func (c CallValidation) ready() error {
	if c.Validator == nil {
		if c.Requests || c.Replies {
			return errors.New("net: CallValidation asks for a check but has no Validator")
		}
		return nil
	}
	if c.Requests && !c.Validator.ChecksRequests() {
		return fmt.Errorf("net: `%s` declares no request schema to check against", c.Validator.service)
	}
	if c.Replies && !c.Validator.ChecksReplies() {
		return fmt.Errorf("net: `%s` declares no reply schema to check against", c.Validator.service)
	}
	return nil
}

// request encodes `req`, checking it first when asked.
func encodeChecked[Req any](req Req, validation CallValidation) ([]byte, error) {
	if err := validation.ready(); err != nil {
		return nil, err
	}
	body, err := jsonEncodeTyped(req)
	if err != nil {
		return nil, err
	}
	if validation.Requests {
		if err := validation.Validator.CheckRequest(body); err != nil {
			return nil, err
		}
	}
	return body, nil
}

func decodeChecked[Resp any](body []byte, validation CallValidation) (Resp, error) {
	if validation.Replies {
		if err := validation.Validator.CheckReply(body); err != nil {
			var zero Resp
			return zero, err
		}
	}
	return jsonDecodeTyped[Resp](body)
}

// replyCheck is the per-item check a validated stream runs, or nil.
func (c CallValidation) replyCheck() func([]byte) error {
	if !c.Replies {
		return nil
	}
	return c.Validator.CheckReply
}

// TypedCallValidated is TypedCall that checks this call's bodies against a
// service's schemas as `validation` says. A request that fails is not
// sent; a reply that fails is an error, not a value.
func TypedCallValidated[Req, Resp any](
	ctx context.Context,
	t *TypedMeshRpc,
	targetNodeID uint64,
	service string,
	req Req,
	validation CallValidation,
) (Resp, error) {
	var zero Resp
	body, err := encodeChecked(req, validation)
	if err != nil {
		return zero, err
	}
	respBody, err := t.raw.Call(ctx, targetNodeID, service, body)
	if err != nil {
		return zero, err
	}
	return decodeChecked[Resp](respBody, validation)
}

// TypedCallServiceValidated is TypedCallService that checks this call's
// bodies; see TypedCallValidated. The provider is picked per call, and
// providers of one service may describe it differently, so build the
// validator from the description the caller was written against.
func TypedCallServiceValidated[Req, Resp any](
	ctx context.Context,
	t *TypedMeshRpc,
	service string,
	req Req,
	validation CallValidation,
) (Resp, error) {
	var zero Resp
	body, err := encodeChecked(req, validation)
	if err != nil {
		return zero, err
	}
	respBody, err := t.raw.CallService(ctx, service, body)
	if err != nil {
		return zero, err
	}
	return decodeChecked[Resp](respBody, validation)
}

// TypedCallStreamingValidated is TypedCallStreaming that checks this
// call's bodies: the request before it is sent, and every item as it
// arrives (the response schema describes one item). The first item that
// fails is returned from Recv as the error in its place, and the stream is
// closed, which cancels the call. The validator must outlive the stream.
func TypedCallStreamingValidated[Req, Resp any](
	ctx context.Context,
	t *TypedMeshRpc,
	targetNodeID uint64,
	service string,
	req Req,
	opts StreamOptions,
	validation CallValidation,
) (*TypedRpcStream[Resp], error) {
	body, err := encodeChecked(req, validation)
	if err != nil {
		return nil, err
	}
	raw, err := t.raw.CallStreaming(ctx, targetNodeID, service, body, opts)
	if err != nil {
		return nil, err
	}
	return &TypedRpcStream[Resp]{raw: raw, check: validation.replyCheck()}, nil
}

// TypedCallServiceStreamingValidated is TypedCallServiceStreaming that
// checks this call's bodies; see TypedCallStreamingValidated.
func TypedCallServiceStreamingValidated[Req, Resp any](
	ctx context.Context,
	t *TypedMeshRpc,
	service string,
	req Req,
	opts StreamOptions,
	validation CallValidation,
) (*TypedRpcStream[Resp], error) {
	body, err := encodeChecked(req, validation)
	if err != nil {
		return nil, err
	}
	raw, err := t.raw.CallServiceStreaming(ctx, service, body, opts)
	if err != nil {
		return nil, err
	}
	return &TypedRpcStream[Resp]{raw: raw, check: validation.replyCheck()}, nil
}
