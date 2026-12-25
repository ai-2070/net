// Package net — nRPC consumer wrapper for the nRPC C ABI.
//
// This is the published Go binding for the nRPC surface: build a
// `*MeshNode` via `NewMeshNode(cfg)` from `mesh.go`, then call
// `NewMeshRpc(node)` to wrap it in a `*MeshRpc` and `Call` /
// `CallService` / `Serve` against the mesh.
//
// # Build prerequisites
//
//   - Build the one shared library: `cargo build --release -p net-ffi`.
//     It lands in `net/crates/net/target/release`, and the cgo prelude
//     links `-lnet` against it.
//   - `bindings/go/rpc-ffi` is an rlib linked into that library. It emits
//     nothing of its own — there is no `libnet_rpc` to build, and no
//     second `-l` to add. Net used to ship one cdylib per surface, each
//     embedding its own copy of the core; linking two put two copies of
//     the core's statics in a process, including the registry
//     `parking_lot` uses to track blocked threads, which made a lock
//     releasable without waking its waiter.
//
// # Lifecycle pattern (mirrors `mesh.go`)
//
//   - Build a `*MeshNode` upstream via `NewMeshNode(cfg)`.
//   - Call `NewMeshRpc(node)` to take an `Arc<MeshNode>` clone and
//     wrap it in a `*MeshRpc`. The wrapper installs a runtime
//     finalizer so dropped values release the C handle, but call
//     `Close()` for deterministic cleanup.
//   - Call `Serve(service, handler)` to register a handler. The
//     returned `*ServeHandle` MUST be closed when the service
//     should stop accepting new requests.
//   - Call `Call(ctx, target, service, payload)` /
//     `CallService(ctx, service, payload)` to invoke a remote
//     handler.
//
// # Error model
//
// Every operation that can fail returns a Go `error`. Failures from
// the wire RPC layer are typed as `*RpcError` with a `Kind`
// discriminator matching the stable `nrpc:` prefix convention used
// by the Node + Python bindings:
//
//   - `RpcKindNoRoute`          — `nrpc:no_route: target=0x... reason=...`
//   - `RpcKindTimeout`          — `nrpc:timeout: elapsed_ms=...`
//   - `RpcKindServerError`      — `nrpc:server_error: status=0x... message=...`
//   - `RpcKindTransport`        — `nrpc:transport: ...`
//   - `RpcKindCodecEncode`      — `nrpc:codec_encode: ...`
//   - `RpcKindCodecDecode`      — `nrpc:codec_decode: ...`
//   - `RpcKindCapabilityDenied` — `nrpc:capability_denied: target=0x... capability=...`
//
// Use `errors.As(err, &rpcErr)` to inspect the kind.
package net

/*
#cgo LDFLAGS: -L${SRCDIR}/../net/crates/net/target/release -lnet
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

// Forward-declared opaque handle types from `libnet_rpc`.
typedef struct MeshRpcHandle MeshRpcHandle;
typedef struct ServeHandleC ServeHandleC;
typedef struct RpcStreamHandleC RpcStreamHandleC;
typedef struct ClientStreamCallHandleC ClientStreamCallHandleC;
typedef struct DuplexCallHandleC DuplexCallHandleC;
typedef struct DuplexSinkHandleC DuplexSinkHandleC;
typedef struct DuplexStreamHandleC DuplexStreamHandleC;
typedef struct RpcRequestStreamHandleC RpcRequestStreamHandleC;
typedef struct RpcResponseSinkHandleC RpcResponseSinkHandleC;

// Handler dispatcher signature — Rust calls back into Go via this
// function pointer to invoke a registered handler. The Go side
// owns `handlerID` lookup and response-buffer allocation.
typedef int (*RpcHandlerFn)(
    uint64_t handler_id,
    const uint8_t* req_ptr,
    size_t req_len,
    uint8_t** out_resp_ptr,
    size_t* out_resp_len,
    char** out_err
);

// Imported FFI surface from `net-rpc-ffi`.
extern uint32_t net_rpc_abi_version(void);
extern int  net_rpc_set_handler_dispatcher(RpcHandlerFn dispatcher);
extern void net_rpc_free_cstring(char* s);
extern void net_rpc_response_free(uint8_t* ptr, size_t len);
extern void net_rpc_find_service_nodes_free(uint64_t* ptr, size_t len);

extern MeshRpcHandle* net_rpc_new(void* node_arc);
extern void net_rpc_free(MeshRpcHandle* handle);
extern uint64_t net_rpc_id(const MeshRpcHandle* handle);

extern int net_rpc_call(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint64_t cancel_token,
    uint8_t** out_resp_ptr, size_t* out_resp_len,
    char** out_err
);

extern int net_rpc_call_service(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint64_t cancel_token,
    uint8_t** out_resp_ptr, size_t* out_resp_len,
    char** out_err
);

extern uint64_t net_rpc_reserve_cancel_token(MeshRpcHandle* handle);
extern void net_rpc_cancel_call(MeshRpcHandle* handle, uint64_t token);

extern int net_rpc_find_service_nodes(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t** out_ptr, size_t* out_count,
    char** out_err
);

extern uint64_t net_rpc_reserve_handler_id(void);
extern ServeHandleC* net_rpc_serve(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    char** out_err
);
extern ServeHandleC* net_rpc_serve_validated(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    int check_requests,
    int check_replies,
    char** out_err
);
extern uint64_t net_rpc_serve_handle_id(const ServeHandleC* handle);
extern void net_rpc_serve_handle_close(ServeHandleC* handle);
extern void net_rpc_serve_handle_free(ServeHandleC* handle);

// N-16: cancellable streaming construction. Pass cancel_token != 0
// to make a parallel net_rpc_cancel_call abort the construction
// block_on before the stream handle materializes; pass 0 to
// short-circuit to the non-cancellable path with no registry
// overhead.
extern int net_rpc_call_streaming(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint32_t stream_window,
    RpcStreamHandleC** out_stream,
    char** out_err
);
extern int net_rpc_call_streaming_cancellable(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint32_t stream_window,
    uint64_t cancel_token,
    RpcStreamHandleC** out_stream,
    char** out_err
);
// Capability-routed streaming call. See net_rpc_call_service for
// the routing semantics; see net_rpc_call_streaming for the
// drain semantics.
extern int net_rpc_call_service_streaming(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint32_t stream_window,
    uint64_t cancel_token,
    RpcStreamHandleC** out_stream,
    char** out_err
);
extern int net_rpc_stream_next(
    RpcStreamHandleC* stream,
    uint8_t** out_chunk_ptr, size_t* out_chunk_len,
    char** out_err
);
extern int net_rpc_stream_grant(RpcStreamHandleC* stream, uint32_t amount);
extern uint64_t net_rpc_stream_call_id(const RpcStreamHandleC* stream);
extern void net_rpc_stream_close(RpcStreamHandleC* stream);
extern void net_rpc_stream_free(RpcStreamHandleC* stream);

// ABI 0x0002 — client-streaming caller-side.
extern int net_rpc_call_client_stream(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    uint64_t deadline_ms,
    uint32_t request_window,
    ClientStreamCallHandleC** out_handle,
    char** out_err
);
extern int net_rpc_call_client_stream_cancellable(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    uint64_t deadline_ms,
    uint32_t request_window,
    uint64_t cancel_token,
    ClientStreamCallHandleC** out_handle,
    char** out_err
);
extern int net_rpc_client_stream_send(
    ClientStreamCallHandleC* handle,
    const uint8_t* body_ptr, size_t body_len,
    char** out_err
);
extern int net_rpc_client_stream_finish(
    ClientStreamCallHandleC* handle,
    uint8_t** out_body_ptr, size_t* out_body_len,
    char** out_err
);
extern uint64_t net_rpc_client_stream_call_id(const ClientStreamCallHandleC* handle);
extern void net_rpc_client_stream_free(ClientStreamCallHandleC* handle);

// ABI 0x0002 — duplex caller-side.
extern int net_rpc_call_duplex(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    uint64_t deadline_ms,
    uint32_t request_window,
    uint32_t stream_window,
    DuplexCallHandleC** out_handle,
    char** out_err
);
extern int net_rpc_call_duplex_cancellable(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    uint64_t deadline_ms,
    uint32_t request_window,
    uint32_t stream_window,
    uint64_t cancel_token,
    DuplexCallHandleC** out_handle,
    char** out_err
);
extern int net_rpc_duplex_send(
    DuplexCallHandleC* handle,
    const uint8_t* body_ptr, size_t body_len,
    char** out_err
);
extern int net_rpc_duplex_finish_sending(DuplexCallHandleC* handle, char** out_err);
extern int net_rpc_duplex_next(
    DuplexCallHandleC* handle,
    uint8_t** out_chunk_ptr, size_t* out_chunk_len,
    char** out_err
);
extern int net_rpc_duplex_into_split(
    DuplexCallHandleC* handle,
    DuplexSinkHandleC** out_sink,
    DuplexStreamHandleC** out_stream,
    char** out_err
);
extern uint64_t net_rpc_duplex_call_id(const DuplexCallHandleC* handle);
extern void net_rpc_duplex_free(DuplexCallHandleC* handle);
extern int net_rpc_duplex_sink_send(
    DuplexSinkHandleC* handle,
    const uint8_t* body_ptr, size_t body_len,
    char** out_err
);
extern int net_rpc_duplex_sink_finish(DuplexSinkHandleC* handle, char** out_err);
extern uint64_t net_rpc_duplex_sink_call_id(const DuplexSinkHandleC* handle);
extern void net_rpc_duplex_sink_free(DuplexSinkHandleC* handle);
extern int net_rpc_duplex_stream_next(
    DuplexStreamHandleC* handle,
    uint8_t** out_chunk_ptr, size_t* out_chunk_len,
    char** out_err
);
extern uint64_t net_rpc_duplex_stream_call_id(const DuplexStreamHandleC* handle);
extern void net_rpc_duplex_stream_free(DuplexStreamHandleC* handle);

// Trampoline that Rust calls back through. Defined below as a Go
// `//export` function and registered via
// `net_rpc_set_handler_dispatcher` during package init. cgo's
// auto-generated header from the //export pragma drops C `const`
// qualifiers (Go has no const), so this forward declaration must
// match the unqualified shape to avoid a `conflicting types` diag
// when both this prelude and `_cgo_export.c` are compiled.
int go_net_rpc_handler_trampoline(
    uint64_t handler_id,
    uint8_t* req_ptr,
    size_t req_len,
    uint8_t** out_resp_ptr,
    size_t* out_resp_len,
    char** out_err
);

// ABI 0x0002 — server-side dispatcher hooks.
extern int net_rpc_request_stream_retire(RpcRequestStreamHandleC* handle);
extern int net_rpc_request_stream_next(
    RpcRequestStreamHandleC* handle,
    uint8_t** out_chunk_ptr, size_t* out_chunk_len
);
extern int net_rpc_response_sink_send(
    RpcResponseSinkHandleC* handle,
    const uint8_t* body_ptr, size_t body_len
);

typedef int (*RpcClientStreamingHandlerFn)(
    uint64_t handler_id,
    RpcRequestStreamHandleC* request_stream,
    uint8_t** out_resp_ptr,
    size_t* out_resp_len,
    char** out_err
);
typedef int (*RpcDuplexHandlerFn)(
    uint64_t handler_id,
    RpcRequestStreamHandleC* request_stream,
    RpcResponseSinkHandleC* response_sink,
    char** out_err
);
extern int  net_rpc_set_client_streaming_handler_dispatcher(
    RpcClientStreamingHandlerFn dispatcher
);
extern int  net_rpc_set_duplex_handler_dispatcher(
    RpcDuplexHandlerFn dispatcher
);

// Server-streaming dispatcher + serve. Mirrors the duplex surface
// minus the request-stream half — handler gets a single request
// body once and pushes response chunks via the sink.
typedef int (*RpcStreamingHandlerFn)(
    uint64_t handler_id,
    const uint8_t* req_ptr, size_t req_len,
    RpcResponseSinkHandleC* response_sink,
    char** out_err);
extern int  net_rpc_set_streaming_handler_dispatcher(
    RpcStreamingHandlerFn dispatcher);
extern ServeHandleC* net_rpc_serve_streaming(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    char** out_err);
extern ServeHandleC* net_rpc_serve_streaming_validated(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    int check_requests,
    int check_replies,
    char** out_err);
// Go-side trampoline registered by registerStreamingDispatcher.
// Drop `const uint8_t*` to `uint8_t*` for the same reason as the
// handler trampoline above — cgo's //export header drops const.
extern int go_net_rpc_streaming_trampoline(
    uint64_t handler_id,
    uint8_t* req_ptr, size_t req_len,
    RpcResponseSinkHandleC* response_sink,
    char** out_err);

extern ServeHandleC* net_rpc_serve_client_stream(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id, uint64_t handler_timeout_ms,
    char** out_err
);
extern ServeHandleC* net_rpc_serve_duplex(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id, uint64_t handler_timeout_ms,
    char** out_err
);

// Trampolines for the two new dispatcher slots. Defined below
// as `//export` functions.
int go_net_rpc_client_streaming_trampoline(
    uint64_t handler_id,
    RpcRequestStreamHandleC* request_stream,
    uint8_t** out_resp_ptr,
    size_t* out_resp_len,
    char** out_err
);
int go_net_rpc_duplex_trampoline(
    uint64_t handler_id,
    RpcRequestStreamHandleC* request_stream,
    RpcResponseSinkHandleC* response_sink,
    char** out_err
);
*/
import "C"

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"runtime/cgo"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// =====================================================================
// Error model
// =====================================================================

// RpcKind is a stable discriminator for `RpcError` variants. The
// values match the segment of the underlying error message between
// the `nrpc:` prefix and the first colon (e.g. `nrpc:timeout: ...`).
type RpcKind string

const (
	RpcKindNoRoute          RpcKind = "no_route"
	RpcKindTimeout          RpcKind = "timeout"
	RpcKindServerError      RpcKind = "server_error"
	RpcKindTransport        RpcKind = "transport"
	RpcKindCodecEncode      RpcKind = "codec_encode"
	RpcKindCodecDecode      RpcKind = "codec_decode"
	RpcKindCapabilityDenied RpcKind = "capability_denied"
	// RpcKindCancelled: the call was cancelled — by this caller's ctx
	// (surfaced as ctx.Err() when ctx is done) or by a mesh-side cancel
	// or teardown. Node and Python type it as RpcCancelledError; Go used
	// to report it as Unknown (SDK audit 2026-10-11).
	RpcKindCancelled RpcKind = "cancelled"
	RpcKindUnknown   RpcKind = "unknown"
)

// RpcError is the typed error surfaced from any Call / CallService
// failure. Use `errors.As(err, &re)` and switch on `re.Kind` to
// dispatch.
type RpcError struct {
	Kind    RpcKind
	Message string
	// Status is the handler's status code for a server_error (for
	// example 0x0009, the org admission denial), parsed from the
	// `status=0xNNNN` field; nil for every other kind. Node and Python
	// expose the same value as `.status`.
	Status *uint16
}

func (e *RpcError) Error() string {
	return fmt.Sprintf("nrpc:%s: %s", e.Kind, e.Message)
}

// parseRpcError takes the structured message produced by
// `format_rpc_error` on the Rust side and returns a typed
// `*RpcError`. The Rust formatter emits `<kind>: <detail>` (no
// `nrpc:` prefix — the prefix is added here so the surface matches
// the Node + Python bindings' string shape).
func parseRpcError(raw string) *RpcError {
	colon := strings.Index(raw, ":")
	if colon == -1 {
		return &RpcError{Kind: RpcKindUnknown, Message: raw}
	}
	kind := RpcKind(strings.TrimSpace(raw[:colon]))
	detail := strings.TrimSpace(raw[colon+1:])
	switch kind {
	case RpcKindServerError:
		return &RpcError{Kind: kind, Message: detail, Status: parseServerStatus(detail)}
	case RpcKindNoRoute, RpcKindTimeout,
		RpcKindTransport, RpcKindCodecEncode, RpcKindCodecDecode,
		RpcKindCapabilityDenied, RpcKindCancelled:
		return &RpcError{Kind: kind, Message: detail}
	}
	return &RpcError{Kind: RpcKindUnknown, Message: raw}
}

// parseServerStatus reads the `status=0xNNNN` field `format_rpc_error`
// writes first in a server_error detail; nil when it is absent or
// malformed.
func parseServerStatus(detail string) *uint16 {
	field, ok := strings.CutPrefix(detail, "status=")
	if !ok {
		return nil
	}
	if end := strings.IndexByte(field, ' '); end >= 0 {
		field = field[:end]
	}
	hex, ok := strings.CutPrefix(field, "0x")
	if !ok {
		return nil
	}
	v, err := strconv.ParseUint(hex, 16, 16)
	if err != nil {
		return nil
	}
	status := uint16(v)
	return &status
}

// =====================================================================
// Handler registry
// =====================================================================

// Handler is the user-facing Go signature for an nRPC handler. It
// receives the request bytes and returns the response bytes, or an
// error. Errors are surfaced to the caller as
// `nrpc:server_error: status=0x4001 message=<err>` per the typed-
// handler contract documented in the Rust SDK.
type Handler func(req []byte) ([]byte, error)

var (
	handlerRegistry sync.Map // handlerID (uint64) -> Handler
	dispatcherOnce  sync.Once
)

// registerDispatcher tells the Rust side which Go function to call
// when a request arrives. Idempotent — only the first call from
// any goroutine takes effect (matches the `OnceLock` semantics on
// the Rust side).
func registerDispatcher() {
	dispatcherOnce.Do(func() {
		// The deallocator must be registered first — see
		// callback_free.go.
		registerCallbackFree()
		if code := C.net_rpc_set_handler_dispatcher(
			(C.RpcHandlerFn)(C.go_net_rpc_handler_trampoline),
		); code != 0 {
			panic(fmt.Sprintf(
				"net: libnet refused the unary RPC handler dispatcher (code %d); "+
					"this Go wrapper and libnet disagree about callback-buffer "+
					"ownership", int(code)))
		}
	})
}

//export go_net_rpc_handler_trampoline
func go_net_rpc_handler_trampoline(
	handlerID C.uint64_t,
	reqPtr *C.uint8_t,
	reqLen C.size_t,
	outRespPtr **C.uint8_t,
	outRespLen *C.size_t,
	outErr **C.char,
) C.int {
	// Look up the registered handler. A miss means `Close()` raced
	// with an in-flight dispatch — surface as a recoverable error.
	val, ok := handlerRegistry.Load(uint64(handlerID))
	if !ok {
		writeCError(outErr, fmt.Sprintf("no handler registered for id %d", uint64(handlerID)))
		return -1
	}
	handler, _ := val.(Handler)

	// Copy request bytes into a Go-owned slice so the user's
	// handler can capture / mutate freely without aliasing the
	// Rust-owned buffer (which is only valid for this call).
	// `goBytesChecked` (not `C.GoBytes`) so an oversized inbound
	// length can't truncate/sign-flip via the 32-bit C.int cast.
	req, okLen := goBytesChecked(reqPtr, reqLen)
	if !okLen {
		writeCError(outErr, fmt.Sprintf("request body length %d exceeds the maximum", uint64(reqLen)))
		return -1
	}

	// Recover from handler panics so a buggy user handler doesn't
	// crash the whole process.
	resp, err := safeCallHandler(handler, req)
	if err != nil {
		writeCError(outErr, err.Error())
		return -1
	}

	// Allocate the response buffer via C.malloc so the Rust side
	// can free it via `libc::free` (matches the contract documented
	// in `net-rpc-ffi/src/lib.rs::RpcHandlerFn`).
	if len(resp) == 0 {
		*outRespPtr = nil
		*outRespLen = 0
		return 0
	}
	cBuf := C.malloc(C.size_t(len(resp)))
	if cBuf == nil {
		writeCError(outErr, "C.malloc returned NULL for response buffer")
		return -1
	}
	C.memmove(cBuf, unsafe.Pointer(&resp[0]), C.size_t(len(resp)))
	*outRespPtr = (*C.uint8_t)(cBuf)
	*outRespLen = C.size_t(len(resp))
	return 0
}

// safeCallHandler runs the user's handler under a defer/recover so
// a panic surfaces as a typed error instead of taking down the
// process via the cgo callback path.
func safeCallHandler(h Handler, req []byte) (resp []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("nrpc handler panicked: %v", r)
		}
	}()
	return h(req)
}

// writeCError copies a Go string into a C.malloc'd CString. The
// Rust side calls `libc::free` after consuming it.
func writeCError(out **C.char, msg string) {
	if out == nil {
		return
	}
	cs := C.CString(msg) // C.malloc-backed; Rust frees via libc::free.
	*out = cs
}

// goBytesChecked turns a `(ptr, size_t len)` pair from the FFI into an
// owned `[]byte`, refusing lengths that don't fit a Go `int`.
//
// It exists because `C.GoBytes(ptr, C.int(len))` casts the length to
// `C.int`, which is 32-bit signed even on 64-bit hosts: a length with
// bit 31 set sign-flips negative (cgo then panics with "negative
// length", crashing the callback before any recover runs), and a
// length >= 4 GiB mod 2^32 yields a short copy that desyncs framing.
// Both are reachable from an inbound mesh peer's request / event body.
// `unsafe.Slice` takes a platform-`int` (64-bit) length and
// `bytes.Clone` copies into a Go-owned slice, sidestepping the
// truncation entirely.
//
// Returns `(nil, true)` for an empty/null payload (the FFI "no body"
// shape) and `(nil, false)` when the length is out of range; callers
// map `false` onto their own error / status convention.
func goBytesChecked(ptr *C.uint8_t, length C.size_t) ([]byte, bool) {
	if length == 0 || ptr == nil {
		return nil, true
	}
	// The same length rule as copyCBuf (cbuf.go), kept in one place.
	l, err := checkedLen(uint64(length))
	if err != nil {
		return nil, false
	}
	view := unsafe.Slice((*byte)(unsafe.Pointer(ptr)), l)
	return bytes.Clone(view), true
}

// =====================================================================
// MeshRpc handle
// =====================================================================

// MeshRpc is a Go wrapper around the C `MeshRpcHandle`. Build via
// `NewMeshRpc(node)` where `node` is a live `*MeshNode` from
// `NewMeshNode(cfg)`.
//
// Concurrency: the handle is guarded by an RWMutex so a `Close()`
// racing arbitrarily many in-flight `Call` / `Serve` / etc.
// invocations can never observe a use-after-free. Method bodies
// take the RLock, validate `handle != nil`, perform the cgo call,
// then drop the lock; `Close` takes the write lock so it sees a
// quiescent set of in-flight ops.
type MeshRpc struct {
	mu     sync.RWMutex
	handle *C.MeshRpcHandle
	// closed snapshot for the cheap pre-check; the lock-guarded
	// `handle != nil` is the load-bearing invariant.
	closed atomic.Bool
	// leases defers the native free past Close while a stream this
	// MeshRpc opened can still fire its cancel token through the handle
	// (see streamCancel).
	leases *handleLeases
}

// NewMeshRpc wraps a live `*MeshNode` in an nRPC consumer. The
// MeshNode keeps owning its handle; this constructor clones the
// inner `Arc<MeshNode>` once and hands it to `net_rpc_new`, which
// takes ownership of the clone.
//
// Installs a runtime finalizer to release the C handle on GC, but
// callers SHOULD `defer rpc.Close()` for deterministic cleanup.
//
// Call chain: NewMeshRpc → node.arcClonePtr() →
// `net_mesh_arc_clone(handle)` → returned `*mut Arc<MeshNode>` →
// `net_rpc_new(node_arc)` → `*MeshRpcHandle`.
func NewMeshRpc(node *MeshNode) (*MeshRpc, error) {
	if node == nil {
		return nil, errors.New("net.NewMeshRpc: node must be non-nil")
	}
	registerDispatcher()
	arcPtr := node.arcClonePtr()
	if arcPtr == nil {
		return nil, errors.New("net.NewMeshRpc: node is shutting down or freed")
	}
	h := C.net_rpc_new(arcPtr)
	if h == nil {
		// `net_rpc_new` only returns NULL on NULL input. Our nil
		// gate above should make this unreachable, but be defensive.
		return nil, errors.New("net_rpc_new returned NULL")
	}
	r := &MeshRpc{handle: h, leases: &handleLeases{}}
	runtime.SetFinalizer(r, (*MeshRpc).finalize)
	return r, nil
}

// withHandle runs `fn` with the live C handle under the read
// lock. Returns ErrRpcClosed if Close has already taken the handle
// down.
func (r *MeshRpc) withHandle(fn func(handle *C.MeshRpcHandle)) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.handle == nil {
		return ErrRpcClosed
	}
	fn(r.handle)
	// Without KeepAlive, escape analysis on aggressively-inlined
	// builds could free `r` between `r.mu.RUnlock()` and the
	// caller's next instruction. The fn body already touched
	// r.handle, so escape analysis usually keeps r live, but
	// "usually" isn't a load-bearing invariant for FFI code.
	runtime.KeepAlive(r)
	return nil
}

// ID returns the monotonic id of this MeshRpc — useful for
// diagnostics / logs that correlate FFI-side state with Go-side
// state.
func (r *MeshRpc) ID() uint64 {
	var id uint64
	_ = r.withHandle(func(h *C.MeshRpcHandle) {
		id = uint64(C.net_rpc_id(h))
	})
	return id
}

// Close releases the C handle. Idempotent. Subsequent operations
// on this MeshRpc return ErrRpcClosed. Blocks briefly on any
// in-flight Call / Serve / etc. — those hold the read lock for
// the duration of their cgo invocation.
func (r *MeshRpc) Close() {
	if r.closed.Swap(true) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	runtime.SetFinalizer(r, nil)
	if r.handle != nil {
		// Freed now, or by the last stream still holding a cancel lease
		// on it. No new lease can start: they are taken under r.mu.
		h := r.handle
		r.handle = nil
		r.leases.closeWith(func() { C.net_rpc_free(h) })
	}
}

func (r *MeshRpc) finalize() { r.Close() }

// ErrRpcClosed is returned by operations on a closed MeshRpc. Named
// distinctly from any `ErrClosed` to avoid collisions with sibling
// modules in this package.
var ErrRpcClosed = errors.New("net.MeshRpc: handle is closed")

// ErrStreamDone signals that a streaming RPC has produced its
// terminal item. Callers MUST stop polling and call `Close()` to
// release the handle.
var ErrStreamDone = errors.New("net.RpcStream: stream is done")

// ErrSplitWhileReceiving is returned by DuplexCall.Split when a Recv is
// parked on the same call. The native side holds the stream across a
// parked Recv, so Split used to block until that Recv returned — forever,
// on a quiet stream. Split before handing the call to goroutines, or
// stop the reader first (SDK audit 2026-10-11).
var ErrSplitWhileReceiving = errors.New("net.DuplexCall: Split while a Recv is in flight")

// ABIVersion returns the C-ABI version exported by the linked
// `libnet_rpc`. Compare against `ExpectedABIVersion` at process
// init to detect drift.
func ABIVersion() uint32 { return uint32(C.net_rpc_abi_version()) }

// ExpectedABIVersion is the C-ABI version this Go wrapper is
// known to be source-compatible with. Bumped in lockstep with
// `NET_RPC_ABI_VERSION` on the Rust side.
//
//   - 0x0001: initial release (lifecycle + unary + Phase B6 streaming)
//   - 0x0002: Phase B8 — client-streaming + duplex caller-side surface
//   - 0x0003: Phase S1-A1 — observer + metrics-snapshot surface
//     (consumed by the typed wrapper's SetObserver / MetricsSnapshot
//     once it lands in G-2).
//   - 0x0004: Phase C-A3 — `net_rpc_reserve_cancel_token` and
//     `net_rpc_cancel_call` gain a leading `MeshRpcHandle*`
//     argument so cancellation routes through the substrate's
//     per-mesh CancelRegistry. BREAKING — every caller must update
//     both signatures.
const ExpectedABIVersion uint32 = 0x0004

// ErrABIMismatch is the typed error returned by CheckABI on a
// version mismatch. Use `errors.Is(err, ErrABIMismatch)` to
// branch.
var ErrABIMismatch = errors.New("net.RPC: linked libnet_rpc ABI version differs from this Go wrapper's expected version")

// CheckABI compares the linked cdylib's exported ABI version
// against ExpectedABIVersion and returns ErrABIMismatch (with
// detail) on drift. Idempotent; cheap.
func CheckABI() error {
	got := ABIVersion()
	if got == ExpectedABIVersion {
		return nil
	}
	return fmt.Errorf("%w: linked = 0x%04x, expected = 0x%04x", ErrABIMismatch, got, ExpectedABIVersion)
}

// init asserts the linked cdylib's ABI version matches the Go
// wrapper's compile-time expectation. Emitting a panic on drift
// is the correct behavior — a wrapper compiled against version A
// linked at runtime against version B has undefined memory layout
// for the opaque handles, and any subsequent FFI call is UB.
//
// Override the panic via the env var
// `NET_RPC_SKIP_ABI_CHECK=1` only when you're knowingly running
// against an in-development cdylib (e.g. CI bisect, local SDK
// debugging). Production code should never set it.
func init() {
	if os.Getenv("NET_RPC_SKIP_ABI_CHECK") == "1" {
		return
	}
	if err := CheckABI(); err != nil {
		panic(err)
	}
}

// =====================================================================
// Calls
// =====================================================================

// Call invokes `service` on `targetNodeID` with `req` as the body.
// Blocks the calling goroutine until the response arrives, the
// deadline fires, or `ctx` is canceled.
//
// If `ctx` cancels mid-call, a watcher goroutine fires
// `net_rpc_cancel_call(handle, token)` to signal the substrate's
// per-mesh CancelRegistry, which short-circuits the in-flight
// call's `select!` arm to `RpcError::Cancelled`. The dropped
// future emits CANCEL on the wire. The call returns `ctx.Err()`
// once the FFI call unblocks. Cancellation is best-effort: a
// race between completion and ctx.Done() lets whichever side
// wins decide the outcome.
func (r *MeshRpc) Call(
	ctx context.Context,
	targetNodeID uint64,
	service string,
	req []byte,
) ([]byte, error) {
	if err := waitingCalls.enter(); err != nil {
		return nil, err
	}
	defer waitingCalls.leave()
	deadlineMs := contextDeadlineMs(ctx)
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	cReq, freeReq := bytesToCBytes(req)
	defer freeReq()

	cancelToken, inflight, stopWatcher := installCancelWatcher(ctx, r)
	defer stopWatcher()

	var outResp *C.uint8_t
	var outRespLen C.size_t
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		inflight.enter(unsafe.Pointer(h))
		defer inflight.leave()
		code = C.net_rpc_call(
			h,
			C.uint64_t(targetNodeID),
			(*C.char)(cService.ptr), cService.len,
			cReq.ptr, cReq.len,
			C.uint64_t(deadlineMs),
			C.uint64_t(cancelToken),
			&outResp, &outRespLen,
			&outErr,
		)
	}); err != nil {
		return nil, err
	}
	return readCancellableResult(ctx, code, outResp, outRespLen, outErr)
}

// CallService invokes `service` on a node selected via local
// service discovery. Same blocking semantics as Call, including
// ctx-driven cancellation.
func (r *MeshRpc) CallService(
	ctx context.Context,
	service string,
	req []byte,
) ([]byte, error) {
	if err := waitingCalls.enter(); err != nil {
		return nil, err
	}
	defer waitingCalls.leave()
	deadlineMs := contextDeadlineMs(ctx)
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	cReq, freeReq := bytesToCBytes(req)
	defer freeReq()

	cancelToken, inflight, stopWatcher := installCancelWatcher(ctx, r)
	defer stopWatcher()

	var outResp *C.uint8_t
	var outRespLen C.size_t
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		inflight.enter(unsafe.Pointer(h))
		defer inflight.leave()
		code = C.net_rpc_call_service(
			h,
			(*C.char)(cService.ptr), cService.len,
			cReq.ptr, cReq.len,
			C.uint64_t(deadlineMs),
			C.uint64_t(cancelToken),
			&outResp, &outRespLen,
			&outErr,
		)
	}); err != nil {
		return nil, err
	}
	return readCancellableResult(ctx, code, outResp, outRespLen, outErr)
}

// FindServiceNodes returns the node IDs advertising
// `nrpc:<service>` in the local capability index. Empty slice ==
// no providers; nil error in that case.
func (r *MeshRpc) FindServiceNodes(service string) ([]uint64, error) {
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)

	var outPtr *C.uint64_t
	var outCount C.size_t
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		code = C.net_rpc_find_service_nodes(
			h,
			(*C.char)(cService.ptr), cService.len,
			&outPtr, &outCount,
			&outErr,
		)
	}); err != nil {
		return nil, err
	}
	if code != 0 {
		err := readCError(outErr)
		return nil, parseRpcError(err)
	}
	if outCount == 0 || outPtr == nil {
		return []uint64{}, nil
	}
	defer C.net_rpc_find_service_nodes_free(outPtr, outCount)
	count := int(outCount)
	src := unsafe.Slice((*uint64)(unsafe.Pointer(outPtr)), count)
	out := make([]uint64, count)
	copy(out, src)
	return out, nil
}

// readCallResult shapes the (code, resp, len, err) tuple that every
// unary call returns into a Go (resp, error) pair.
func readCallResult(
	code C.int,
	respPtr *C.uint8_t,
	respLen C.size_t,
	errPtr *C.char,
) ([]byte, error) {
	if code != 0 {
		msg := readCError(errPtr)
		return nil, parseRpcError(msg)
	}
	if respLen == 0 || respPtr == nil {
		return []byte{}, nil
	}
	defer C.net_rpc_response_free(respPtr, respLen)
	src := unsafe.Slice((*byte)(unsafe.Pointer(respPtr)), int(respLen))
	out := make([]byte, int(respLen))
	copy(out, src)
	return out, nil
}

// readCancellableResult is `readCallResult` plus ctx-aware error
// remapping: when the call was aborted via the cancellation
// surface and ctx is also done, surface ctx.Err() so callers
// matching on `errors.Is(err, context.Canceled)` work as
// expected. Otherwise behaves identically to readCallResult.
func readCancellableResult(
	ctx context.Context,
	code C.int,
	respPtr *C.uint8_t,
	respLen C.size_t,
	errPtr *C.char,
) ([]byte, error) {
	out, err := readCallResult(code, respPtr, respLen, errPtr)
	if err == nil {
		return out, nil
	}
	// A cancellation while the caller's ctx is done is that ctx firing:
	// surface ctx.Err() so `errors.Is(err, context.Canceled)` works. A
	// cancellation ctx did not cause stays RpcKindCancelled.
	if ctx != nil && ctx.Err() != nil {
		if rpcErr, ok := err.(*RpcError); ok && rpcErr.Kind == RpcKindCancelled {
			return nil, ctx.Err()
		}
	}
	return nil, err
}

// installCancelWatcher reserves a cancel token from the mesh's
// substrate-level CancelRegistry and, if `ctx` has a Done channel,
// spawns a watcher goroutine that fires
// `net_rpc_cancel_call(handle, token)` when ctx fires. Returns the
// token and a `stop` callback the caller MUST `defer` so the
// watcher exits even on the success path. Idempotent stop.
//
// `ctx == nil` or a context without a Done channel returns
// `(0, noop)`: no token, no watcher, no cancel surface — the FFI
// call runs in the non-cancellable fast path.
//
// ABI 0x0004: token reservation and cancel routing are scoped to
// the mesh. Reservation goes through `r.withHandle`; the cancel fires
// through the returned inflightCancel, which the call arms with its
// live handle (enter/leave) for the span it is inside native code. If
// the call is not in flight, the cancel is remembered or dropped.
func installCancelWatcher(ctx context.Context, r *MeshRpc) (uint64, *inflightCancel, func()) {
	if ctx == nil || ctx.Done() == nil || r == nil {
		return 0, nil, func() {}
	}
	var token uint64
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		token = uint64(C.net_rpc_reserve_cancel_token(h))
	}); err != nil {
		return 0, nil, func() {}
	}
	if token == 0 {
		return 0, nil, func() {}
	}
	// The cancel fires against the handle the call itself published while
	// inside native code (see inflightCancel) — never via r.withHandle,
	// which deadlocks against a queued Close.
	ic := newInflightCancel(token, func(h unsafe.Pointer, t uint64) {
		C.net_rpc_cancel_call((*C.MeshRpcHandle)(h), C.uint64_t(t))
	})
	return token, ic, ic.watchCtx(ctx.Done())
}

// =====================================================================
// Streaming
// =====================================================================

// parseStreamError classifies one midstream `out_err` message in the wire
// vocabulary of the surface that OPENED the stream. A public stream carries
// the bare nRPC shape (`timeout: …` — parseRpcError); an org stream carries
// the canonical `org:` wire (`org:rpc:timeout: …` — parseOrgError, the same
// vocabulary net_org_call's failures speak), so one parser per vocabulary,
// chosen at construction, and a binding never guesses a domain from the
// wrong shape.
func parseStreamError(orgErrors bool, msg string) error {
	if orgErrors {
		return parseOrgError(msg)
	}
	return parseRpcError(msg)
}

// StreamOptions configures a streaming call's flow control. The
// zero value uses the default window of 64 chunks.
type StreamOptions struct {
	// Window installs `nrpc-stream-window-initial=<window>` on the
	// REQUEST. Server pumps up to `window` chunks ahead before
	// pausing for credit. Auto-grant from
	// `(*RpcStream).Recv` keeps the credit at roughly `window`.
	// Zero == the default of 64 chunks.
	Window uint32
}

// streamHandleGuard coordinates in-flight FFI ops on a streaming
// handle against a single one-shot free WITHOUT holding a lock across
// the (blocking) cgo call — so Close / a ctx-cancel can request
// teardown without blocking behind a parked Recv/Send (#1, and the
// follow-up review that flagged lock-across-blocking-call wedging
// Close).
//
// An op brackets its cgo call with enter()/leave(). The free path
// calls requestFree(): if no op is in flight it frees immediately,
// otherwise the last op to leave() runs the free. free() therefore
// runs EXACTLY ONCE, always AFTER every in-flight cgo call has
// returned (no use-after-free), and the free path NEVER blocks (no
// close-path deadlock / liveness hang).
//
// Heap-allocated and shared with the ctx-cancel watcher so the watcher
// holds no reference to the owning struct, preserving the GC finalizer.
type streamHandleGuard struct {
	// bit 0 = teardown requested; bits >= 1 = in-flight op count.
	state atomic.Int64
	// free performs the actual FFI teardown; invoked exactly once.
	free func()
	// wake, when set, fires the call's substrate cancel token. The
	// first requestFree runs it BEFORE waiting on in-flight ops: an op
	// parked inside native code (Recv / Send / Finish) never returns on
	// its own, so without the cancel the deferred free — and the CANCEL
	// on the wire — never happened (SDK audit 2026-10-11).
	wake func()
	// cause records the first thing that ended the call (a
	// teardownCause), set once and never overwritten except by a clean
	// end (see markEnded). It is written BEFORE the closing bit, so any
	// op that sees the guard closing also sees why. Recv reads it rather
	// than the caller's ctx: a ctx that fires after Close or after the
	// stream ended did not truncate anything.
	cause atomic.Int32
}

// teardownCause says what ended a streaming call; see
// streamHandleGuard.cause.
type teardownCause = int32

const (
	// teardownNone: the call is still live.
	teardownNone teardownCause = iota
	// teardownLocal: Close, Finish, Split or the finalizer.
	teardownLocal
	// teardownCtx: the caller's ctx fired and its watcher tore the call
	// down.
	teardownCtx
	// teardownEnded: the call reached its terminal frame or a terminal
	// mid-stream error on its own.
	teardownEnded
)

// recordCause sets the teardown cause if none is recorded yet.
func (g *streamHandleGuard) recordCause(c teardownCause) {
	g.cause.CompareAndSwap(teardownNone, c)
}

// markEnded records a clean end. It overrides a cause recorded earlier: a
// stream whose terminal frame arrived was delivered in full, whatever
// teardown raced it.
func (g *streamHandleGuard) markEnded() {
	g.cause.Store(teardownEnded)
}

// markFailed records a terminal mid-stream error, unless a teardown cause
// is already recorded (that teardown is what produced the error).
func (g *streamHandleGuard) markFailed() {
	g.recordCause(teardownEnded)
}

// tornDownByCtx reports whether the caller's ctx is what ended the call.
func (g *streamHandleGuard) tornDownByCtx() bool {
	return g.cause.Load() == teardownCtx
}

func newStreamHandleGuard(free func()) *streamHandleGuard {
	return &streamHandleGuard{free: free}
}

// closing reports whether teardown has been requested.
func (g *streamHandleGuard) closing() bool {
	return g.state.Load()&1 != 0
}

// busy reports whether an op is in flight.
func (g *streamHandleGuard) busy() bool {
	return g.state.Load()>>1 != 0
}

// enter registers an in-flight op. Returns false if teardown has
// already been requested (the op must abort without touching the
// handle). On true the caller MUST pair it with exactly one leave().
func (g *streamHandleGuard) enter() bool {
	for {
		s := g.state.Load()
		if s&1 != 0 {
			return false
		}
		if g.state.CompareAndSwap(s, s+2) {
			return true
		}
	}
}

// leave deregisters an in-flight op. If teardown was requested while
// this op ran and it is the last one out, it runs free().
func (g *streamHandleGuard) leave() {
	for {
		s := g.state.Load()
		ns := s - 2
		if g.state.CompareAndSwap(s, ns) {
			if ns == 1 { // teardown bit set, in-flight count now 0
				g.free()
			}
			return
		}
	}
}

// requestFree marks the guard closing (idempotent — only the first
// caller wins). Frees immediately if no op is in flight, otherwise the
// last op to leave() will. Never blocks.
func (g *streamHandleGuard) requestFree() {
	g.requestFreeWaking(true, teardownLocal)
}

// requestFreeByCtx is requestFree for the ctx-cancel watcher: it records
// the caller's ctx as the teardown cause (if nothing else ended the call
// first), so Recv can report ctx.Err() for it and only for it.
func (g *streamHandleGuard) requestFreeByCtx() {
	g.requestFreeWaking(true, teardownCtx)
}

// requestFreeQuiet is requestFree without the wake: for a terminal op
// that hands the call on rather than ending it. DuplexCall.Split is the
// one caller — its own enter() is still counted in flight, so
// requestFree would always see an op in flight and fire the substrate
// cancel, killing the very call the split halves now own (code review
// 2026-10-11, GO-1).
func (g *streamHandleGuard) requestFreeQuiet() {
	g.requestFreeWaking(false, teardownLocal)
}

func (g *streamHandleGuard) requestFreeWaking(wake bool, cause teardownCause) {
	// Cause first, closing bit second: whoever observes closing (a later
	// enter, or the op the wake below returns) also observes the cause.
	// When several requesters race, the first to record wins, which is
	// the first to ask.
	g.recordCause(cause)
	for {
		s := g.state.Load()
		if s&1 != 0 {
			return // already closing — another caller owns the free
		}
		switch {
		case s>>1 == 0: // no ops in flight
			if g.state.CompareAndSwap(s, s|1) {
				g.free()
				return
			}
		case wake && g.wake != nil:
			// Wake the parked op; its leave() then runs the free. The
			// wake counts itself in flight, so the free (which releases
			// what the wake fires through, see streamCancel) cannot run
			// until the wake has returned.
			if g.state.CompareAndSwap(s, (s|1)+2) {
				g.wake()
				g.leave()
				return
			}
		default:
			if g.state.CompareAndSwap(s, s|1) {
				return
			}
		}
	}
}

// spawnCtxCancelWatcher wires ctx cancellation to a streamHandleGuard
// teardown. Returns the cancel func and a done channel that closes once
// the watcher has requested the free, or (nil, nil) when ctx has no Done
// channel (nothing to watch).
//
// The spawned goroutine captures ONLY the heap guard — never the owning
// call/stream struct — so the GC finalizer is preserved when the user
// neither cancels ctx nor calls Close. Whichever of Close / this watcher
// requests teardown first runs the free: once, and only after in-flight
// Recv/Send/Grant ops have drained (no use-after-free, no blocking).
func spawnCtxCancelWatcher(
	ctx context.Context,
	guard *streamHandleGuard,
) (context.CancelFunc, chan struct{}) {
	if ctx == nil || ctx.Done() == nil {
		return nil, nil
	}
	watchCtx, cancel := context.WithCancel(ctx)
	watcherDone := make(chan struct{})
	go func() {
		<-watchCtx.Done()
		// watchCtx is also cancelled by the owner's Close / Split to stop
		// this goroutine. Only the caller's own ctx counts as a ctx
		// teardown; the owner already recorded its own cause before
		// cancelling, so this is belt and braces.
		if ctx.Err() != nil {
			guard.requestFreeByCtx()
		} else {
			guard.requestFree()
		}
		close(watcherDone)
	}()
	return cancel, watcherDone
}

// handleLeases keeps a parent's native cancel handle (a MeshRpc's own
// handle, or an OrgClient's nodeCanceller) alive past the parent's Close
// while streams it opened still hold a streamCancel on it. Leases are taken
// under the parent's read lock with the handle live, and closeWith runs
// under its write lock, so no lease starts after Close.
type handleLeases struct {
	mu   sync.Mutex
	n    int
	free func() // the deferred native free, set by closeWith
}

func (l *handleLeases) acquire() {
	l.mu.Lock()
	l.n++
	l.mu.Unlock()
}

func (l *handleLeases) release() {
	l.mu.Lock()
	l.n--
	var free func()
	if l.n == 0 && l.free != nil {
		free, l.free = l.free, nil
	}
	l.mu.Unlock()
	if free != nil {
		free()
	}
}

// closeWith frees now if no lease is held, else leaves the free to the
// last release.
func (l *handleLeases) closeWith(free func()) {
	l.mu.Lock()
	if l.n != 0 {
		l.free = free
		l.mu.Unlock()
		return
	}
	l.mu.Unlock()
	free()
}

// nodeCanceller fires substrate cancel tokens on a mesh node through a
// native handle of its own: a bare MeshRpc handle, which is only an Arc of
// the node. The token registry is per mesh (MeshNode::cancel), so a token
// reserved through any handle on the node is cancelled through this one.
//
// OrgClient streams fire through it rather than through the client's own
// handle. Freeing the native OrgClient is the step that drops its
// consumer-audience lease, and Close must do that at once; it cannot wait
// for the last stream the client opened to let go of its cancel lease. The
// canceller is what the streams lease instead.
type nodeCanceller struct {
	h *C.MeshRpcHandle
}

// newNodeCanceller returns nil when the node is shutting down or freed.
func newNodeCanceller(node *MeshNode) *nodeCanceller {
	arcPtr := node.arcClonePtr()
	if arcPtr == nil {
		return nil
	}
	h := C.net_rpc_new(arcPtr) // consumes arcPtr
	if h == nil {
		return nil
	}
	return &nodeCanceller{h: h}
}

func (n *nodeCanceller) cancel(token uint64) {
	C.net_rpc_cancel_call(n.h, C.uint64_t(token))
}

// free must run once, after the last cancel.
func (n *nodeCanceller) free() {
	C.net_rpc_free(n.h)
	n.h = nil
}

// streamCancel fires a streaming call's substrate cancel token: the wake a
// streamHandleGuard runs on teardown, so Close or a ctx cancel reaches an op
// parked in native code.
//
// It fires through a native handle of the parent's on a lease
// (handleLeases), not through the parent's lock and current handle. The
// wake used to TryRLock the parent and read its handle: after the parent's
// Close the handle was nil, and with the parent's Close queued the TryRLock
// failed, so the one wake attempt was lost and the op stayed parked until
// the call's deadline (bug audit 2026-11-14 GRPC-02). Native parent free
// only drops one handle; it never ended the streams, so they need their own
// way to fire.
//
// Reference counted: the guard owning the call holds one reference and
// releases it after the native free; a split duplex call's shared
// lifetime takes its own (splitLife). The last release drops the lease. A
// nil *streamCancel (token 0) is valid and does nothing.
type streamCancel struct {
	fireFn func()
	drop   func()
	refs   atomic.Int32
}

func newStreamCancel(fire func(), leases *handleLeases) *streamCancel {
	sc := &streamCancel{fireFn: fire, drop: leases.release}
	sc.refs.Store(1)
	return sc
}

func (s *streamCancel) fire() {
	if s != nil {
		s.fireFn()
	}
}

func (s *streamCancel) retain() {
	if s != nil {
		s.refs.Add(1)
	}
}

func (s *streamCancel) release() {
	if s != nil && s.refs.Add(-1) == 0 {
		s.drop()
	}
}

// wakeHook is the guard's wake: nil when there is no token.
func (s *streamCancel) wakeHook() func() {
	if s == nil {
		return nil
	}
	return s.fire
}

// reserveStreamCancel reserves a substrate cancel token for a streaming
// call and returns it with the streamCancel its streamHandleGuard fires on
// teardown. Token 0 (closed MeshRpc / reservation failed) yields a nil
// streamCancel and the non-cancellable constructor path. The caller owns
// the returned reference: it goes to the call's guard, or is released if
// construction fails.
//
// The closure captures only the leased handle and the token, never the
// call struct or `r` (finalizers stay live).
func (r *MeshRpc) reserveStreamCancel() (uint64, *streamCancel) {
	var token uint64
	var leased *C.MeshRpcHandle
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		token = uint64(C.net_rpc_reserve_cancel_token(h))
		if token != 0 {
			r.leases.acquire()
			leased = h
		}
	}); err != nil || token == 0 {
		return 0, nil
	}
	return token, newStreamCancel(func() {
		C.net_rpc_cancel_call(leased, C.uint64_t(token))
	}, r.leases)
}

// watchStreamConstruction arms ctx cancellation for the span a streaming
// constructor is inside native code. The constructor's block_on awaits the
// peer's initial-frame ACK; spawnCtxCancelWatcher only exists once the
// handle does, so without this a ctx cancelled mid-construction could not
// abort that wait — the constructor sat out the full call deadline (code
// review 2026-10-11).
//
// The cancel fires the substrate token the constructor was given, against
// the handle the call publishes via inflightCancel (enter/leave inside
// withHandle) — never via r.withHandle, which deadlocks against a queued
// Close. The returned stop MUST run on every exit path (defer it); it joins
// the watcher. Token 0 or a ctx without Done yields (nil, noop).
func watchStreamConstruction(ctx context.Context, token uint64) (*inflightCancel, func()) {
	if token == 0 || ctx == nil || ctx.Done() == nil {
		return nil, func() {}
	}
	ic := newInflightCancel(token, func(h unsafe.Pointer, t uint64) {
		C.net_rpc_cancel_call((*C.MeshRpcHandle)(h), C.uint64_t(t))
	})
	return ic, ic.watchCtx(ctx.Done())
}

// streamConstructError classifies a failed streaming construction. A
// cancellation while the caller's ctx is done is that ctx firing: surface
// ctx.Err() so `errors.Is(err, context.Canceled)` works, as the unary
// paths do (readCancellableResult).
func streamConstructError(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		var rpcErr *RpcError
		if errors.As(err, &rpcErr) && rpcErr.Kind == RpcKindCancelled {
			return ctx.Err()
		}
	}
	return err
}

// RpcStream is an open streaming RPC call. Recv blocks until the
// next chunk arrives, the deadline fires, or the stream
// terminates. Close MUST be called eventually (defer is fine);
// dropping a stream without Close leaks the C handle until the
// finalizer runs.
type RpcStream struct {
	rpc    *MeshRpc
	handle *C.RpcStreamHandleC
	callID uint64
	// orgErrors routes midstream error classification through
	// parseOrgError instead of parseRpcError: a stream opened by
	// net_org_call_streaming carries the canonical `org:` wire on its
	// out_err (net_org.h's error model — the same vocabulary
	// net_org_call's failures speak), never the bare nRPC `<kind>:`
	// shape. See parseStreamError.
	orgErrors bool
	// guard serializes Recv/Grant against the FFI free without
	// holding a lock across the (blocking) cgo call. Heap-allocated
	// so the watcher goroutine can hold it without keeping the
	// RpcStream alive (which would defeat the finalizer). See
	// streamHandleGuard.
	guard *streamHandleGuard
	// cancel fires the ctx-cancel watcher goroutine's parent
	// context so it unblocks and exits when Close() runs even
	// if the user-supplied ctx never cancels.
	cancel context.CancelFunc
	// watcherDone latches when the watcher goroutine has fully
	// exited. Close waits on it before returning so the user can
	// rely on "no goroutine still touches this stream after
	// Close returns" — important for callers that drop the
	// *RpcStream reference immediately after Close (or rely on
	// SetFinalizer-free heap reuse).
	watcherDone chan struct{}
	// ctx is the context the stream was opened with, kept only so Recv can
	// report ctx.Err() for a teardown the ctx caused (see streamRecvError).
	// Whether it caused it is guard.cause, recorded at teardown, never
	// ctx.Err() read later. Nil for a stream opened without one.
	ctx context.Context
}

// streamRecvError classifies a failed Recv. A cancellation the caller's
// ctx caused (its watcher recorded the teardown) surfaces as ctx.Err() so
// `errors.Is(err, context.Canceled)` works, exactly as the unary paths
// (readCancellableResult) and stream construction (streamConstructError)
// do. A cancellation from anything else, including a Close that a later
// ctx cancel merely followed, stays RpcKindCancelled.
func streamRecvError(ctx context.Context, byCtx bool, err error) error {
	if !byCtx {
		return err
	}
	return streamConstructError(ctx, err)
}

// CallStreaming opens a streaming RPC. The returned RpcStream
// MUST be Closed (defer is fine). If `ctx` cancels before the
// stream terminates, a watcher goroutine fires `Close()` on the
// stream; the watcher pins to the stream's lifetime so it doesn't
// leak past Close.
func (r *MeshRpc) CallStreaming(
	ctx context.Context,
	targetNodeID uint64,
	service string,
	req []byte,
	opts StreamOptions,
) (*RpcStream, error) {
	if err := waitingCalls.enter(); err != nil {
		return nil, err
	}
	defer waitingCalls.leave()
	deadlineMs := contextDeadlineMs(ctx)
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	cReq, freeReq := bytesToCBytes(req)
	defer freeReq()

	cancelToken, sc := r.reserveStreamCancel()
	// Arm ctx for the blocking construction itself; stopped on every exit.
	constructing, stopConstructing := watchStreamConstruction(ctx, cancelToken)
	defer stopConstructing()
	var outStream *C.RpcStreamHandleC
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		constructing.enter(unsafe.Pointer(h))
		defer constructing.leave()
		code = C.net_rpc_call_streaming_cancellable(
			h,
			C.uint64_t(targetNodeID),
			(*C.char)(cService.ptr), cService.len,
			cReq.ptr, cReq.len,
			C.uint64_t(deadlineMs),
			C.uint32_t(opts.Window),
			C.uint64_t(cancelToken),
			&outStream,
			&outErr,
		)
	}); err != nil {
		sc.release()
		return nil, err
	}
	if code != 0 {
		sc.release()
		msg := readCError(outErr)
		return nil, streamConstructError(ctx, parseRpcError(msg))
	}
	handlePtr := outStream
	guard := newStreamHandleGuard(func() {
		C.net_rpc_stream_close(handlePtr)
		C.net_rpc_stream_free(handlePtr)
		sc.release()
	})
	guard.wake = sc.wakeHook()
	stream := &RpcStream{
		rpc:    r,
		handle: outStream,
		callID: uint64(C.net_rpc_stream_call_id(outStream)),
		guard:  guard,
		ctx:    ctx,
	}
	runtime.SetFinalizer(stream, (*RpcStream).finalize)

	// On ctx cancel, tear the stream down. Close waits on watcherDone so
	// the user can drop the *RpcStream immediately after Close returns
	// without a watcher still poking at fields. (Lifecycle/GC proof in
	// spawnCtxCancelWatcher.)
	stream.cancel, stream.watcherDone = spawnCtxCancelWatcher(ctx, guard)
	return stream, nil
}

// CallServiceStreaming opens a capability-routed streaming RPC.
// Mirrors CallService for target resolution + cap-auth gate;
// mirrors CallStreaming for the chunk-iterator return shape.
// The returned RpcStream MUST be Closed (defer is fine); ctx
// cancel triggers Close via the same watcher goroutine as
// CallStreaming.
func (r *MeshRpc) CallServiceStreaming(
	ctx context.Context,
	service string,
	req []byte,
	opts StreamOptions,
) (*RpcStream, error) {
	if err := waitingCalls.enter(); err != nil {
		return nil, err
	}
	defer waitingCalls.leave()
	deadlineMs := contextDeadlineMs(ctx)
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	cReq, freeReq := bytesToCBytes(req)
	defer freeReq()

	cancelToken, sc := r.reserveStreamCancel()
	// Arm ctx for the blocking construction itself; stopped on every exit.
	constructing, stopConstructing := watchStreamConstruction(ctx, cancelToken)
	defer stopConstructing()
	var outStream *C.RpcStreamHandleC
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		constructing.enter(unsafe.Pointer(h))
		defer constructing.leave()
		code = C.net_rpc_call_service_streaming(
			h,
			(*C.char)(cService.ptr), cService.len,
			cReq.ptr, cReq.len,
			C.uint64_t(deadlineMs),
			C.uint32_t(opts.Window),
			C.uint64_t(cancelToken),
			&outStream,
			&outErr,
		)
	}); err != nil {
		sc.release()
		return nil, err
	}
	if code != 0 {
		sc.release()
		msg := readCError(outErr)
		return nil, streamConstructError(ctx, parseRpcError(msg))
	}
	handlePtr := outStream
	guard := newStreamHandleGuard(func() {
		C.net_rpc_stream_close(handlePtr)
		C.net_rpc_stream_free(handlePtr)
		sc.release()
	})
	guard.wake = sc.wakeHook()
	stream := &RpcStream{
		rpc:    r,
		handle: outStream,
		callID: uint64(C.net_rpc_stream_call_id(outStream)),
		guard:  guard,
		ctx:    ctx,
	}
	runtime.SetFinalizer(stream, (*RpcStream).finalize)

	stream.cancel, stream.watcherDone = spawnCtxCancelWatcher(ctx, guard)
	return stream, nil
}

// CallID returns the server-assigned id for this streaming call —
// useful for trace correlation.
func (s *RpcStream) CallID() uint64 { return s.callID }

// Recv blocks until the next chunk arrives or the stream
// terminates. Returns `ErrStreamDone` (wrapped) on clean end. A
// mid-stream protocol error returns a typed `*RpcError`. After
// any non-nil error EXCEPT `ErrStreamDone`, the stream is closed
// implicitly and further Recv returns `ErrStreamDone`.
//
// When the context the stream was opened with tears the stream down,
// Recv returns that context's error (`context.Canceled` /
// `context.DeadlineExceeded`), both for the Recv the cancellation woke
// and for every Recv after it. It never reports `ErrStreamDone` for a
// stream the caller's own context tore down: a cancelled stream is
// truncated, and reading that as a clean end would hide the loss. A
// context that is cancelled only after Close, after the clean end, or
// after a mid-stream error changes nothing: Recv keeps returning
// `ErrStreamDone`.
func (s *RpcStream) Recv() ([]byte, error) {
	// enter()/leave() bracket the (blocking) cgo call WITHOUT holding
	// a lock across it, so Close / the watcher can request teardown
	// without wedging behind this Recv (#1). The free runs only once
	// this op has left, so s.handle stays valid for the whole call.
	if !s.guard.enter() {
		// Torn down. If the caller's ctx did it, say so.
		if s.ctx != nil && s.guard.tornDownByCtx() {
			if err := s.ctx.Err(); err != nil {
				return nil, err
			}
		}
		return nil, ErrStreamDone
	}
	defer s.guard.leave()
	var outChunk *C.uint8_t
	var outChunkLen C.size_t
	var outErr *C.char
	if err := waitingStreams.enter(); err != nil {
		return nil, err
	}
	defer waitingStreams.leave()
	code := C.net_rpc_stream_next(s.handle, &outChunk, &outChunkLen, &outErr)
	switch code {
	case 0: // chunk
		if outChunkLen == 0 || outChunk == nil {
			return []byte{}, nil
		}
		defer C.net_rpc_response_free(outChunk, outChunkLen)
		src := unsafe.Slice((*byte)(unsafe.Pointer(outChunk)), int(outChunkLen))
		out := make([]byte, int(outChunkLen))
		copy(out, src)
		return out, nil
	case -6: // NET_RPC_ERR_STREAM_DONE — clean end
		// Delivered in full: a ctx that fires from here on did not
		// truncate anything.
		s.guard.markEnded()
		return nil, ErrStreamDone
	case -2: // NET_RPC_ERR_CALL_FAILED — mid-stream error
		msg := readCError(outErr)
		// Terminal unless a teardown already explains it: either way a
		// later ctx cancel must not rewrite the outcome.
		s.guard.markFailed()
		return nil, streamRecvError(s.ctx, s.guard.tornDownByCtx(), parseStreamError(s.orgErrors, msg))
	default:
		msg := readCError(outErr)
		return nil, fmt.Errorf("net_rpc_stream_next returned %d: %s", int(code), msg)
	}
}

// Grant gives the server `amount` more credits. No-op if flow
// control wasn't enabled for this stream OR the stream is already
// done.
func (s *RpcStream) Grant(amount uint32) {
	if !s.guard.enter() {
		return
	}
	defer s.guard.leave()
	C.net_rpc_stream_grant(s.handle, C.uint32_t(amount))
}

// Close cancels the stream (best-effort CANCEL to the server) and
// releases the C handle. Idempotent. Joins the ctx-cancel watcher
// goroutine (the one CallStreaming may have spawned) before
// returning, so the user can drop this *RpcStream reference
// immediately afterwards without a residual goroutine still
// touching the freed FFI handle.
//
// Self-deadlock-safe: when Close runs from inside the watcher
// itself (user-supplied ctx canceled → watcher woke → calls
// Close), the watcher closes watcherDone *before* invoking Close,
// so the wait below sees a closed channel and returns immediately.
func (s *RpcStream) Close() {
	runtime.SetFinalizer(s, nil)
	// Request teardown: frees now if idle, else the last in-flight
	// Recv/Grant frees on its way out. Never blocks behind a parked
	// Recv. Idempotent and race-safe against the ctx-cancel watcher —
	// the free closure (net_rpc_stream_close + _free) runs exactly once.
	s.guard.requestFree()

	// Trigger the watcher's exit (no-op if it never started).
	if s.cancel != nil {
		s.cancel()
	}

	// Wait for the watcher to acknowledge that it won't touch the
	// stream anymore. Bounded by an internal cap so a buggy
	// watcher (shouldn't happen — the goroutine is one line of
	// our code) can't wedge a caller forever; Close's contract is
	// "FFI handle released," and we honor that even on the
	// degenerate path.
	if s.watcherDone != nil {
		select {
		case <-s.watcherDone:
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (s *RpcStream) finalize() { s.Close() }

// =====================================================================
// ServeHandle
// =====================================================================

// ServeHandle represents a registered handler. Close it to stop
// accepting new requests; in-flight requests still complete
// (mirrors the H8 fix in the Rust SDK).
type ServeHandle struct {
	rpc       *MeshRpc
	handle    *C.ServeHandleC
	handlerID uint64
	closed    atomic.Bool
}

// ErrAlreadyServing is returned by Serve when the underlying
// MeshNode already has a handler registered for the requested
// service. Use `errors.Is(err, ErrAlreadyServing)` to dispatch.
var ErrAlreadyServing = errors.New("net.Serve: service already served by this MeshNode")

// ServeOptions tweaks Serve's per-handler behavior. Zero value
// uses the binding defaults (60s handler timeout).
type ServeOptions struct {
	// HandlerTimeout caps the per-call wait for the Go-side
	// handler to respond. Past this, the caller observes
	// `RpcStatus::Internal` "Go handler did not respond within
	// N ms" so the in-flight slot doesn't leak. Zero means
	// "use default" (60s); set to a large value to disable
	// effectively (not recommended — a stuck handler holds a
	// runtime worker indefinitely). A positive value is rounded up
	// to whole milliseconds, so a sub-millisecond timeout is 1 ms,
	// never the default.
	HandlerTimeout time.Duration
	// CheckRequests checks each request against the description this
	// node declared for the service (DescribeService, which must come
	// first) before the handler runs. A request that fails is answered
	// with status 0x8002 and the handler does not run.
	//
	// Honored by Serve and ServeStreaming. Registration fails, leaving
	// nothing registered, when the service is not described, its
	// description names a codec other than JSON, or it has no request
	// schema. ServeClientStream and ServeDuplex do not check bodies:
	// they refuse CheckRequests and CheckReplies with
	// ErrChecksNotSupported instead of ignoring them.
	CheckRequests bool
	// CheckReplies checks each reply against the same description
	// before it is sent. A reply that fails is withheld and answered
	// with status 0x8003. On a stream every item is checked (the
	// response schema describes one item): the first that fails is
	// withheld with every item after it, and the stream ends with
	// 0x8003.
	CheckReplies bool
}

// ErrChecksNotSupported is returned when ServeOptions.CheckRequests or
// CheckReplies is set on a call shape that does not check bodies against
// a schema: ServeClientStream and ServeDuplex. A registration that took
// the flags and checked nothing would look validated to whoever wrote it.
var ErrChecksNotSupported = errors.New(
	"net: CheckRequests / CheckReplies are not supported on this call shape; " +
		"clear them, and check each item with a ServiceValidator")

// refuseChecks reports ErrChecksNotSupported when `opts` asks for a check.
func refuseChecks(opts ServeOptions, shape string) error {
	if opts.CheckRequests || opts.CheckReplies {
		return fmt.Errorf("%s: %w", shape, ErrChecksNotSupported)
	}
	return nil
}

// checkFlag is a bool as the C int the validated serve calls take.
func checkFlag(on bool) C.int {
	if on {
		return 1
	}
	return 0
}

// serveTimeoutMs converts ServeOptions.HandlerTimeout to the native
// millisecond cap, where 0 selects the 60 s default. A positive timeout
// under a millisecond rounds UP to 1 ms: truncating it to 0 swapped a
// short cap for the default (bug audit 2026-11-14 GRPC-06).
func serveTimeoutMs(d time.Duration) uint64 {
	if d <= 0 {
		return 0
	}
	ms := d.Milliseconds()
	if d%time.Millisecond != 0 {
		ms++
	}
	return uint64(ms)
}

// Serve registers `handler` for `service` with binding defaults.
// See ServeWithOptions for tunables.
func (r *MeshRpc) Serve(service string, handler Handler) (*ServeHandle, error) {
	return r.ServeWithOptions(service, handler, ServeOptions{})
}

// ServeWithOptions registers `handler` for `service`. The
// returned `*ServeHandle` MUST be closed when the service should
// stop accepting new requests.
//
// Pre-registers the handler in the Go-side dispatch registry
// BEFORE crossing the FFI boundary, closing the
// "request-arrives-before-Store" race: a request landing in the
// Tokio dispatcher between `serve_rpc` returning and any
// language-side bookkeeping must always find the callable.
func (r *MeshRpc) ServeWithOptions(service string, handler Handler, opts ServeOptions) (*ServeHandle, error) {
	if handler == nil {
		return nil, errors.New("net.Serve: handler must be non-nil")
	}
	registerDispatcher()

	// 1. Reserve the id Rust will use for this handler. The Rust
	//    side hands out monotonic ids and never reuses; an unused
	//    reservation is harmless.
	hID := uint64(C.net_rpc_reserve_handler_id())

	// 2. Insert the callable BEFORE calling serve. Even if the
	//    very first request lands the instant `net_rpc_serve`
	//    returns, the trampoline finds the handler.
	handlerRegistry.Store(hID, handler)

	cService := stringToCBytes(service)
	defer C.free(cService.ptr)

	timeoutMs := serveTimeoutMs(opts.HandlerTimeout)

	var outErr *C.char
	var handle *C.ServeHandleC
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		if opts.CheckRequests || opts.CheckReplies {
			handle = C.net_rpc_serve_validated(
				h,
				(*C.char)(cService.ptr), cService.len,
				C.uint64_t(hID),
				C.uint64_t(timeoutMs),
				checkFlag(opts.CheckRequests),
				checkFlag(opts.CheckReplies),
				&outErr,
			)
			return
		}
		handle = C.net_rpc_serve(
			h,
			(*C.char)(cService.ptr), cService.len,
			C.uint64_t(hID),
			C.uint64_t(timeoutMs),
			&outErr,
		)
	}); err != nil {
		// MeshRpc is closed — drop the registry insert.
		handlerRegistry.Delete(hID)
		return nil, err
	}
	if handle == nil {
		// Roll the registry insert back so a retry doesn't trip
		// over a stale dispatcher entry — and so we don't leak
		// the user's `handler` reference forever.
		handlerRegistry.Delete(hID)
		msg := readCError(outErr)
		// Surface ServeError::AlreadyServing as a typed sentinel
		// so callers can branch on `errors.Is(err, ErrAlreadyServing)`.
		// The Rust side's `Display` for ServeError emits messages
		// like `"serve failed: already serving service \"...\""`;
		// match on the substring to map.
		if strings.Contains(msg, "already serving") {
			return nil, fmt.Errorf("%w: %s", ErrAlreadyServing, msg)
		}
		return nil, fmt.Errorf("serve failed: %s", msg)
	}

	sh := &ServeHandle{rpc: r, handle: handle, handlerID: hID}
	runtime.SetFinalizer(sh, (*ServeHandle).finalize)
	return sh, nil
}

// HandlerID returns the FFI-side id of this registered handler —
// useful for correlating logs with the Rust-side metrics.
func (s *ServeHandle) HandlerID() uint64 { return s.handlerID }

// Close unregisters the handler and releases the C handle.
// Idempotent.
func (s *ServeHandle) Close() {
	if s.closed.Swap(true) {
		return
	}
	runtime.SetFinalizer(s, nil)
	C.net_rpc_serve_handle_close(s.handle)
	C.net_rpc_serve_handle_free(s.handle)
	s.handle = nil
	handlerRegistry.Delete(s.handlerID)
}

func (s *ServeHandle) finalize() { s.Close() }

// =====================================================================
// Internal helpers
// =====================================================================

// cBuf bundles a C-allocated buffer's pointer and length so the
// caller can free both with one defer.
type cBuf struct {
	ptr unsafe.Pointer
	len C.size_t
}

// stringToCBytes copies `s` to a freshly-allocated C buffer (NOT
// NUL-terminated). Returns the pointer + length; caller frees with
// `C.free(buf.ptr)`.
func stringToCBytes(s string) cBuf {
	if len(s) == 0 {
		return cBuf{ptr: nil, len: 0}
	}
	cs := C.CBytes([]byte(s))
	return cBuf{ptr: cs, len: C.size_t(len(s))}
}

// bytesToCBytes copies `b` to a C buffer iff non-empty. Returns the
// buffer + a freer (no-op for the empty case).
func bytesToCBytes(b []byte) (cReqBuf, func()) {
	if len(b) == 0 {
		return cReqBuf{ptr: nil, len: 0}, func() {}
	}
	cs := C.CBytes(b)
	return cReqBuf{ptr: (*C.uint8_t)(cs), len: C.size_t(len(b))},
		func() { C.free(cs) }
}

// cReqBuf bundles a C buffer typed for the `req_ptr` parameter of
// the FFI calls.
type cReqBuf struct {
	ptr *C.uint8_t
	len C.size_t
}

// readCError pulls the message out of a `**char` out-param and
// frees the underlying C string. Idempotent on NULL.
func readCError(p *C.char) string {
	if p == nil {
		return "unknown error (no detail)"
	}
	defer C.net_rpc_free_cstring(p)
	return C.GoString(p)
}

// contextDeadlineMs translates `ctx.Deadline()` into a positive
// millisecond delta the Rust side can install as a per-call
// deadline. Zero means "no deadline" on the Rust side; we map a
// missing or already-expired deadline to zero so the Rust call
// either succeeds quickly or surfaces its own NoRoute / Timeout.
func contextDeadlineMs(ctx context.Context) uint64 {
	if ctx == nil {
		return 0
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return 0
	}
	d := time.Until(deadline)
	if d <= 0 {
		return 0
	}
	return uint64(d.Milliseconds())
}

// _ keeps the cgo handle import alive — even though we don't use it
// directly here, downstream extensions of this file (e.g. attaching
// arbitrary user_data to a handler beyond the simple registry) will.
var _ = cgo.Handle(0)

// =====================================================================
// ABI 0x0002 — Client-streaming caller-side
// =====================================================================

// ClientStreamOptions configures a client-streaming call's
// upload-direction flow control. Zero value disables flow
// control (caller sends as fast as the publish path can take).
type ClientStreamOptions struct {
	// RequestWindow installs `nrpc-request-window-initial=<n>` on
	// the initial REQUEST. Caller's Send blocks until credit
	// becomes available; server refills via REQUEST_GRANT after
	// each consumed chunk. Zero == no flow control.
	RequestWindow uint32
}

// ClientStreamCall is an open client-streaming RPC call. Push
// chunks via Send, then call Finish to await the terminal
// response. Close MUST be called eventually (defer is fine) if
// Finish wasn't reached.
//
// **Lifecycle note.** If `ctx != nil && ctx.Done() != nil` (i.e.
// a cancellable parent context), a watcher goroutine is spawned to
// propagate ctx-cancel into a CANCEL on the wire. The goroutine
// references only heap-allocated cells (the shared `closed`
// pointer, the C handle pointer, the watcherDone channel) — NOT
// the ClientStreamCall itself. This is load-bearing: capturing
// `call` in the goroutine would prevent GC, defeat the finalizer,
// and leak a goroutine + call forever if the user neither cancels
// ctx nor calls Close. The shared-cell pattern lets the finalizer
// run on user-dropped calls; the finalizer then invokes Close,
// which cancels watchCtx, which wakes the goroutine, which exits
// cleanly.
type ClientStreamCall struct {
	rpc    *MeshRpc
	handle *C.ClientStreamCallHandleC
	callID uint64
	// orgErrors — see RpcStream.orgErrors. Set by
	// newClientStreamCallFromOrg (net_org_call_client_stream).
	orgErrors bool
	// guard serializes Send against the FFI free without holding a
	// lock across the (blocking) cgo call. Heap-allocated so the
	// watcher can hold it without keeping the call alive. See
	// streamHandleGuard.
	guard       *streamHandleGuard
	cancel      context.CancelFunc
	watcherDone chan struct{}
}

// CallClientStream opens a client-streaming RPC. The returned
// *ClientStreamCall MUST be Finished or Closed; dropping without
// either leaks the C handle until the finalizer runs.
//
// `ctx` is honored two ways: the deadline (if set) is forwarded
// to the SDK as the call deadline; if `ctx` cancels before the
// caller calls Finish / Close, a watcher goroutine fires
// Close() on the call.
func (r *MeshRpc) CallClientStream(
	ctx context.Context,
	targetNodeID uint64,
	service string,
	opts ClientStreamOptions,
) (*ClientStreamCall, error) {
	if err := waitingCalls.enter(); err != nil {
		return nil, err
	}
	defer waitingCalls.leave()
	deadlineMs := contextDeadlineMs(ctx)
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)

	cancelToken, sc := r.reserveStreamCancel()
	// Arm ctx for the blocking construction itself; stopped on every exit.
	constructing, stopConstructing := watchStreamConstruction(ctx, cancelToken)
	defer stopConstructing()
	var outHandle *C.ClientStreamCallHandleC
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		constructing.enter(unsafe.Pointer(h))
		defer constructing.leave()
		code = C.net_rpc_call_client_stream_cancellable(
			h,
			C.uint64_t(targetNodeID),
			(*C.char)(cService.ptr), cService.len,
			C.uint64_t(deadlineMs),
			C.uint32_t(opts.RequestWindow),
			C.uint64_t(cancelToken),
			&outHandle,
			&outErr,
		)
	}); err != nil {
		sc.release()
		return nil, err
	}
	if code != 0 {
		sc.release()
		msg := readCError(outErr)
		return nil, streamConstructError(ctx, parseRpcError(msg))
	}
	handlePtr := outHandle
	guard := newStreamHandleGuard(func() {
		C.net_rpc_client_stream_free(handlePtr)
		sc.release()
	})
	guard.wake = sc.wakeHook()
	call := &ClientStreamCall{
		rpc:    r,
		handle: outHandle,
		callID: uint64(C.net_rpc_client_stream_call_id(outHandle)),
		guard:  guard,
	}
	runtime.SetFinalizer(call, (*ClientStreamCall).finalize)

	call.cancel, call.watcherDone = spawnCtxCancelWatcher(ctx, guard)
	return call, nil
}

// CallID returns the server-assigned id for diagnostics.
func (c *ClientStreamCall) CallID() uint64 { return c.callID }

// Send pushes one body chunk. Encodes as the initial REQUEST
// (first call) or as a REQUEST_CHUNK (subsequent). Returns
// ErrStreamDone if Finish or Close already terminated the call.
func (c *ClientStreamCall) Send(body []byte) error {
	if !c.guard.enter() {
		return ErrStreamDone
	}
	defer c.guard.leave()
	if err := waitingCalls.enter(); err != nil {
		return err
	}
	defer waitingCalls.leave()
	cBody, freeBody := bytesToCBytes(body)
	defer freeBody()
	var outErr *C.char
	code := C.net_rpc_client_stream_send(c.handle, cBody.ptr, cBody.len, &outErr)
	switch code {
	case 0:
		return nil
	case -6: // STREAM_DONE
		return ErrStreamDone
	case -2: // CALL_FAILED
		return parseStreamError(c.orgErrors, readCError(outErr))
	default:
		return fmt.Errorf("net_rpc_client_stream_send returned %d: %s", int(code), readCError(outErr))
	}
}

// Finish closes the upload direction (emits REQUEST_END) and
// awaits the server's terminal response. Returns the response
// body on success. Consumes the call — subsequent Send / Finish
// return ErrStreamDone, and Close becomes a no-op.
func (c *ClientStreamCall) Finish() ([]byte, error) {
	if err := waitingCalls.enter(); err != nil {
		return nil, err
	}
	defer waitingCalls.leave()
	// Finish is the terminal op: enter() as an op (fails with
	// ErrStreamDone if Close/the watcher already requested teardown),
	// run the finish cgo call, then requestFree()+leave() so the free
	// runs once this op (and any still-draining Send) has left — never
	// under a live op, and without blocking.
	if !c.guard.enter() {
		return nil, ErrStreamDone
	}
	runtime.SetFinalizer(c, nil)
	var outBody *C.uint8_t
	var outBodyLen C.size_t
	var outErr *C.char
	code := C.net_rpc_client_stream_finish(c.handle, &outBody, &outBodyLen, &outErr)
	c.guard.requestFree()
	defer c.guard.leave()
	if c.cancel != nil {
		defer c.cancel()
	}
	switch code {
	case 0:
		if outBodyLen == 0 || outBody == nil {
			return []byte{}, nil
		}
		defer C.net_rpc_response_free(outBody, outBodyLen)
		src := unsafe.Slice((*byte)(unsafe.Pointer(outBody)), int(outBodyLen))
		out := make([]byte, int(outBodyLen))
		copy(out, src)
		return out, nil
	case -2: // CALL_FAILED
		return nil, parseStreamError(c.orgErrors, readCError(outErr))
	case -6: // STREAM_DONE
		return nil, ErrStreamDone
	default:
		return nil, fmt.Errorf("net_rpc_client_stream_finish returned %d: %s", int(code), readCError(outErr))
	}
}

// Close releases the call. Implicit CANCEL via the SDK's Drop
// impl if Finish hasn't completed. Idempotent.
func (c *ClientStreamCall) Close() {
	runtime.SetFinalizer(c, nil)
	// Request teardown: frees now if idle, else the last in-flight
	// Send (or Finish) frees on its way out. Never blocks. Idempotent
	// and race-safe against Finish / the watcher.
	c.guard.requestFree()
	if c.cancel != nil {
		c.cancel()
	}
}

func (c *ClientStreamCall) finalize() { c.Close() }

// =====================================================================
// ABI 0x0002 — Duplex caller-side
// =====================================================================

// DuplexOptions configures a duplex call's flow control. Both
// directions are independently opt-in.
type DuplexOptions struct {
	// RequestWindow — upload-direction credit window. Same
	// semantics as ClientStreamOptions.RequestWindow.
	RequestWindow uint32
	// StreamWindow — response-direction credit window. Same
	// semantics as StreamOptions.Window on the existing
	// CallStreaming path.
	StreamWindow uint32
}

// DuplexCall is an open duplex RPC call (combined send +
// receive). Push request chunks via Send, drain response chunks
// via Recv. FinishSending closes the upload side but keeps the
// response stream open. Split peels the call into independent
// Sink + Stream halves.
//
// Close MUST be called eventually if neither FinishSending+Recv
// drains nor Split was used (Split transfers ownership to the
// two halves; calling Close on the original after Split is a
// no-op).
type DuplexCall struct {
	rpc    *MeshRpc
	handle *C.DuplexCallHandleC
	callID uint64
	// orgErrors — see RpcStream.orgErrors. Set by newDuplexCallFromOrg
	// (net_org_call_duplex); Split's halves inherit it.
	orgErrors bool
	// guard serializes Send/Recv/FinishSending against the FFI free
	// without holding a lock across the (blocking) cgo call.
	// Heap-allocated so the watcher can hold it without keeping the
	// call alive. See streamHandleGuard.
	guard       *streamHandleGuard
	cancel      context.CancelFunc
	watcherDone chan struct{}
	// sc fires the call's cancel token and ctx is the caller's; Split
	// hands both to the halves' shared lifetime (splitLife).
	sc  *streamCancel
	ctx context.Context
	// Split/Recv handshake (sequentially consistent atomics): Split raises
	// splitting, then backs out if a Recv is in flight; a Recv counts
	// itself in, then backs out if a Split has started. One of the two
	// always sees the other, so Split never parks behind a Recv.
	recvActive atomic.Int32
	splitting  atomic.Bool
}

// CallDuplex opens a duplex call. ctx semantics same as
// CallClientStream.
func (r *MeshRpc) CallDuplex(
	ctx context.Context,
	targetNodeID uint64,
	service string,
	opts DuplexOptions,
) (*DuplexCall, error) {
	if err := waitingCalls.enter(); err != nil {
		return nil, err
	}
	defer waitingCalls.leave()
	deadlineMs := contextDeadlineMs(ctx)
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)

	cancelToken, sc := r.reserveStreamCancel()
	// Arm ctx for the blocking construction itself; stopped on every exit.
	constructing, stopConstructing := watchStreamConstruction(ctx, cancelToken)
	defer stopConstructing()
	var outHandle *C.DuplexCallHandleC
	var outErr *C.char
	var code C.int
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		constructing.enter(unsafe.Pointer(h))
		defer constructing.leave()
		code = C.net_rpc_call_duplex_cancellable(
			h,
			C.uint64_t(targetNodeID),
			(*C.char)(cService.ptr), cService.len,
			C.uint64_t(deadlineMs),
			C.uint32_t(opts.RequestWindow),
			C.uint32_t(opts.StreamWindow),
			C.uint64_t(cancelToken),
			&outHandle,
			&outErr,
		)
	}); err != nil {
		sc.release()
		return nil, err
	}
	if code != 0 {
		sc.release()
		msg := readCError(outErr)
		return nil, streamConstructError(ctx, parseRpcError(msg))
	}
	handlePtr := outHandle
	guard := newStreamHandleGuard(func() {
		C.net_rpc_duplex_free(handlePtr)
		sc.release()
	})
	guard.wake = sc.wakeHook()
	call := &DuplexCall{
		rpc:    r,
		handle: outHandle,
		callID: uint64(C.net_rpc_duplex_call_id(outHandle)),
		guard:  guard,
		sc:     sc,
		ctx:    ctx,
	}
	runtime.SetFinalizer(call, (*DuplexCall).finalize)

	call.cancel, call.watcherDone = spawnCtxCancelWatcher(ctx, guard)
	return call, nil
}

// CallID returns the server-assigned id for diagnostics.
func (d *DuplexCall) CallID() uint64 { return d.callID }

// Send pushes one body chunk to the server.
func (d *DuplexCall) Send(body []byte) error {
	if !d.guard.enter() {
		return ErrStreamDone
	}
	defer d.guard.leave()
	if err := waitingCalls.enter(); err != nil {
		return err
	}
	defer waitingCalls.leave()
	cBody, freeBody := bytesToCBytes(body)
	defer freeBody()
	var outErr *C.char
	code := C.net_rpc_duplex_send(d.handle, cBody.ptr, cBody.len, &outErr)
	switch code {
	case 0:
		return nil
	case -6:
		return ErrStreamDone
	case -2:
		return parseStreamError(d.orgErrors, readCError(outErr))
	default:
		return fmt.Errorf("net_rpc_duplex_send returned %d: %s", int(code), readCError(outErr))
	}
}

// FinishSending closes the upload direction. The response stream
// stays open for subsequent Recv calls until the server's
// terminal frame arrives.
func (d *DuplexCall) FinishSending() error {
	if !d.guard.enter() {
		return ErrStreamDone
	}
	defer d.guard.leave()
	var outErr *C.char
	code := C.net_rpc_duplex_finish_sending(d.handle, &outErr)
	switch code {
	case 0:
		return nil
	case -6:
		return ErrStreamDone
	case -2:
		return parseStreamError(d.orgErrors, readCError(outErr))
	default:
		return fmt.Errorf("net_rpc_duplex_finish_sending returned %d: %s", int(code), readCError(outErr))
	}
}

// Recv blocks until the next response chunk arrives or the
// stream terminates. Returns ErrStreamDone on clean end.
func (d *DuplexCall) Recv() ([]byte, error) {
	d.recvActive.Add(1)
	defer d.recvActive.Add(-1)
	// A Split under way either backs out (it saw this Recv counted in)
	// or completes and closes the guard — both promptly, as Split never
	// waits. Wait for whichever: returning ErrStreamDone on sight told a
	// reader a live call had ended cleanly when the Split backed out
	// (code review 2026-10-11, GO-4).
	for d.splitting.Load() {
		if d.guard.closing() {
			return nil, ErrStreamDone // split: the halves own the call now
		}
		runtime.Gosched()
	}
	if !d.guard.enter() {
		return nil, ErrStreamDone
	}
	defer d.guard.leave()
	var outChunk *C.uint8_t
	var outChunkLen C.size_t
	var outErr *C.char
	if err := waitingStreams.enter(); err != nil {
		return nil, err
	}
	defer waitingStreams.leave()
	code := C.net_rpc_duplex_next(d.handle, &outChunk, &outChunkLen, &outErr)
	switch code {
	case 0:
		if outChunkLen == 0 || outChunk == nil {
			return []byte{}, nil
		}
		defer C.net_rpc_response_free(outChunk, outChunkLen)
		src := unsafe.Slice((*byte)(unsafe.Pointer(outChunk)), int(outChunkLen))
		out := make([]byte, int(outChunkLen))
		copy(out, src)
		return out, nil
	case -6:
		return nil, ErrStreamDone
	case -2:
		return nil, parseStreamError(d.orgErrors, readCError(outErr))
	default:
		return nil, fmt.Errorf("net_rpc_duplex_next returned %d: %s", int(code), readCError(outErr))
	}
}

// Split peels the duplex call into independent send + receive
// halves. After Split returns successfully the original call is
// "done" — Send / FinishSending / Recv / Close on it become
// no-ops. CANCEL fires only when BOTH split halves drop without
// a clean close.
//
// Split does not wait for a Recv on the same call: with one in flight it
// returns ErrSplitWhileReceiving and leaves the call usable (the native
// side holds the stream across a parked Recv, so waiting could block
// forever). A Recv that starts while a Split is under way waits for its
// outcome: ErrStreamDone once the split succeeds, a normal Recv if it
// backs out. Split before handing the call to goroutines.
func (d *DuplexCall) Split() (*DuplexSink, *DuplexStream, error) {
	d.splitting.Store(true)
	if d.recvActive.Load() != 0 {
		d.splitting.Store(false)
		return nil, nil, ErrSplitWhileReceiving
	}
	// Split is the terminal op. enter() fails (ErrStreamDone) if
	// Close/the watcher already requested teardown.
	if !d.guard.enter() {
		return nil, nil, ErrStreamDone
	}
	runtime.SetFinalizer(d, nil)
	// The halves' shared lifetime takes its own reference on the call's
	// cancel capability BEFORE the original guard can free (and release
	// the original's reference) below.
	d.sc.retain()
	var outSink *C.DuplexSinkHandleC
	var outStream *C.DuplexStreamHandleC
	var outErr *C.char
	code := C.net_rpc_duplex_into_split(d.handle, &outSink, &outStream, &outErr)
	// Terminal: request teardown and leave so the empty shell is freed
	// once this op (and any draining Send/Recv) has left. The split
	// halves below use the new outSink/outStream handles, not d.handle.
	// Quiet: the call lives on in the halves, so no substrate cancel.
	d.guard.requestFreeQuiet()
	d.guard.leave()
	if d.cancel != nil {
		d.cancel()
	}
	if code != 0 {
		d.sc.release()
		msg := readCError(outErr)
		switch code {
		case -6:
			return nil, nil, ErrStreamDone
		default:
			return nil, nil, fmt.Errorf("net_rpc_duplex_into_split returned %d: %s", int(code), msg)
		}
	}
	// Each half carries its own streamHandleGuard so Close / the GC
	// finalizer can request teardown without holding a lock across the
	// blocking Recv/Send cgo call, and the free never runs while an op
	// is in flight (same #1 use-after-free fix as DuplexCall).
	sinkHandle := outSink
	streamHandle := outStream
	life := &splitLife{
		sc:     d.sc,
		sink:   newStreamHandleGuard(func() { C.net_rpc_duplex_sink_free(sinkHandle) }),
		stream: newStreamHandleGuard(func() { C.net_rpc_duplex_stream_free(streamHandle) }),
	}
	life.open.Store(2)
	life.watch(d.ctx)
	sink := &DuplexSink{
		rpc:       d.rpc,
		handle:    outSink,
		callID:    d.callID,
		orgErrors: d.orgErrors,
		guard:     life.sink,
		life:      life,
	}
	stream := &DuplexStream{
		rpc:       d.rpc,
		handle:    outStream,
		callID:    d.callID,
		orgErrors: d.orgErrors,
		guard:     life.stream,
		life:      life,
	}
	runtime.SetFinalizer(sink, (*DuplexSink).finalize)
	runtime.SetFinalizer(stream, (*DuplexStream).finalize)
	return sink, stream, nil
}

// splitLife is what the two halves of a split duplex call share: the call's
// cancel capability and the caller's ctx, which outlive either half alone.
//
// Split used to free the original wrapper, stop its ctx watcher and give
// the halves neither a watcher nor a wake (bug audit 2026-11-14 GRPC-01).
// A ctx cancelled after Split never reached the native token, and closing
// both halves while a Recv was parked left that Recv (and the stream half's
// free) waiting for the server. Now a ctx cancel marks both halves torn
// down and fires the token; and when the last half closes with an op still
// in flight, the token fires so that op returns and its half frees. Closing
// ONE half fires nothing: the call lives on in the other, and the native
// side cancels only when both halves are gone.
//
// The watcher goroutine captures only this struct and the guards, never the
// halves, so their finalizers stay live.
type splitLife struct {
	sc           *streamCancel // nil when the call has no token
	sink, stream *streamHandleGuard
	open         atomic.Int32 // halves not yet closed (or finished)
	stopWatch    context.CancelFunc
}

// watch arms the caller's ctx for the halves. No-op when ctx cannot fire.
func (l *splitLife) watch(ctx context.Context) {
	if ctx == nil || ctx.Done() == nil {
		return
	}
	watchCtx, stop := context.WithCancel(ctx)
	l.stopWatch = stop
	l.sc.retain() // the watcher's own reference
	go func() {
		defer l.sc.release()
		<-watchCtx.Done()
		if ctx.Err() == nil {
			return // stopped because both halves closed
		}
		l.sink.requestFreeByCtx()
		l.stream.requestFreeByCtx()
		l.sc.fire() // wake an op parked in either half
	}()
}

// halfDone records that one half was closed or finished; each half calls it
// once. The last one stops the ctx watch, wakes any op still in flight, and
// drops the shared reference on the cancel capability.
func (l *splitLife) halfDone() {
	if l.open.Add(-1) != 0 {
		return
	}
	if l.stopWatch != nil {
		l.stopWatch()
	}
	if l.sink.busy() || l.stream.busy() {
		l.sc.fire()
	}
	l.sc.release()
}

// Close releases the call. Idempotent.
func (d *DuplexCall) Close() {
	runtime.SetFinalizer(d, nil)
	// Request teardown: frees now if idle, else the last in-flight
	// Send/Recv/FinishSending frees on its way out. Never blocks.
	// Idempotent and race-safe against Split / the watcher.
	d.guard.requestFree()
	if d.cancel != nil {
		d.cancel()
	}
}

func (d *DuplexCall) finalize() { d.Close() }

// DuplexSink is the send-half of a Split'd duplex call.
type DuplexSink struct {
	rpc    *MeshRpc
	handle *C.DuplexSinkHandleC
	callID uint64
	// orgErrors — see RpcStream.orgErrors. Inherited from the owning
	// DuplexCall at Split.
	orgErrors bool
	// guard serializes Send/Finish against the FFI free without holding
	// a lock across the blocking cgo call. See streamHandleGuard.
	guard *streamHandleGuard
	// life is shared with the stream half; done latches this half's
	// one halfDone call.
	life *splitLife
	done atomic.Bool
}

// CallID returns the server-assigned id.
func (s *DuplexSink) CallID() uint64 { return s.callID }

// Send pushes one body chunk.
func (s *DuplexSink) Send(body []byte) error {
	if !s.guard.enter() {
		return ErrStreamDone
	}
	defer s.guard.leave()
	if err := waitingCalls.enter(); err != nil {
		return err
	}
	defer waitingCalls.leave()
	cBody, freeBody := bytesToCBytes(body)
	defer freeBody()
	var outErr *C.char
	code := C.net_rpc_duplex_sink_send(s.handle, cBody.ptr, cBody.len, &outErr)
	switch code {
	case 0:
		return nil
	case -6:
		return ErrStreamDone
	case -2:
		return parseStreamError(s.orgErrors, readCError(outErr))
	default:
		return fmt.Errorf("net_rpc_duplex_sink_send returned %d: %s", int(code), readCError(outErr))
	}
}

// Finish closes the upload direction (emits REQUEST_END).
// Consumes the sink — subsequent Send returns ErrStreamDone.
func (s *DuplexSink) Finish() error {
	// Terminal op: enter() fails (ErrStreamDone) if Close / the
	// finalizer already requested teardown and the handle is gone.
	if !s.guard.enter() {
		return ErrStreamDone
	}
	runtime.SetFinalizer(s, nil)
	var outErr *C.char
	code := C.net_rpc_duplex_sink_finish(s.handle, &outErr)
	// Request teardown and leave: the guard runs the sink_free once this
	// op (and any racing Send) has left — never while one is in flight.
	s.guard.requestFree()
	s.guard.leave()
	// Finished is this half's end; nothing calls Close for it after this.
	if !s.done.Swap(true) {
		s.life.halfDone()
	}
	switch code {
	case 0:
		return nil
	case -6:
		return ErrStreamDone
	case -2:
		return parseStreamError(s.orgErrors, readCError(outErr))
	default:
		return fmt.Errorf("net_rpc_duplex_sink_finish returned %d: %s", int(code), readCError(outErr))
	}
}

// Close releases the sink half without explicitly emitting
// REQUEST_END. Idempotent and race-safe against a parked Send/Finish.
func (s *DuplexSink) Close() {
	runtime.SetFinalizer(s, nil)
	s.guard.requestFree()
	if !s.done.Swap(true) {
		s.life.halfDone()
	}
}

func (s *DuplexSink) finalize() { s.Close() }

// DuplexStream is the receive-half of a Split'd duplex call.
type DuplexStream struct {
	rpc    *MeshRpc
	handle *C.DuplexStreamHandleC
	callID uint64
	// orgErrors — see RpcStream.orgErrors. Inherited from the owning
	// DuplexCall at Split.
	orgErrors bool
	// guard serializes Recv against the FFI free without holding a lock
	// across the blocking cgo call. See streamHandleGuard.
	guard *streamHandleGuard
	// life is shared with the sink half; done latches this half's one
	// halfDone call.
	life *splitLife
	done atomic.Bool
}

// CallID returns the server-assigned id.
func (s *DuplexStream) CallID() uint64 { return s.callID }

// Recv blocks until the next response chunk arrives or the
// stream terminates. Returns ErrStreamDone on clean end.
func (s *DuplexStream) Recv() ([]byte, error) {
	if !s.guard.enter() {
		return nil, ErrStreamDone
	}
	defer s.guard.leave()
	var outChunk *C.uint8_t
	var outChunkLen C.size_t
	var outErr *C.char
	if err := waitingStreams.enter(); err != nil {
		return nil, err
	}
	defer waitingStreams.leave()
	code := C.net_rpc_duplex_stream_next(s.handle, &outChunk, &outChunkLen, &outErr)
	switch code {
	case 0:
		if outChunkLen == 0 || outChunk == nil {
			return []byte{}, nil
		}
		defer C.net_rpc_response_free(outChunk, outChunkLen)
		src := unsafe.Slice((*byte)(unsafe.Pointer(outChunk)), int(outChunkLen))
		out := make([]byte, int(outChunkLen))
		copy(out, src)
		return out, nil
	case -6:
		return nil, ErrStreamDone
	case -2:
		return nil, parseStreamError(s.orgErrors, readCError(outErr))
	default:
		return nil, fmt.Errorf("net_rpc_duplex_stream_next returned %d: %s", int(code), readCError(outErr))
	}
}

// Close releases the stream half. Idempotent and race-safe against a
// parked Recv.
func (s *DuplexStream) Close() {
	runtime.SetFinalizer(s, nil)
	s.guard.requestFree()
	if !s.done.Swap(true) {
		s.life.halfDone()
	}
}

func (s *DuplexStream) finalize() { s.Close() }

// =====================================================================
// ABI 0x0002 — Server-side handlers
// =====================================================================

// RequestStreamRecv is the Go-side view of an inbound
// client-streaming or duplex request stream. The handler's
// callback receives a *RequestStreamRecv and pulls request
// chunks via Recv until ErrStreamDone.
//
// Lifetime: bounded by the handler callback. The underlying C
// handle is owned by the Rust FFI side; the Go wrapper here is
// just a thin reference. After the callback returns, the
// underlying handle is freed by Rust — the Go wrapper MUST NOT
// be retained past the callback.
type RequestStreamRecv struct {
	handle *C.RpcRequestStreamHandleC
	// gate brackets every Recv's cgo call. The trampoline retires it
	// before returning to Rust (which then frees the handle): a
	// goroutine the handler spawned sees ErrStreamDone afterwards, and
	// one parked in native next is woken and waited for first. See
	// serverHandleGate.
	gate serverHandleGate
}

// retire is called by the trampoline once the handler has returned.
func (r *RequestStreamRecv) retire() {
	r.gate.retire(func() { C.net_rpc_request_stream_retire(r.handle) })
}

// Recv blocks until the next inbound chunk arrives. Returns
// ErrStreamDone on caller-side REQUEST_END or CANCEL.
func (r *RequestStreamRecv) Recv() ([]byte, error) {
	if r == nil || r.handle == nil || !r.gate.enter() {
		return nil, ErrStreamDone
	}
	defer r.gate.leave()
	var outChunk *C.uint8_t
	var outChunkLen C.size_t
	code := C.net_rpc_request_stream_next(r.handle, &outChunk, &outChunkLen)
	switch code {
	case 0:
		if outChunkLen == 0 || outChunk == nil {
			return []byte{}, nil
		}
		defer C.net_rpc_response_free(outChunk, outChunkLen)
		src := unsafe.Slice((*byte)(unsafe.Pointer(outChunk)), int(outChunkLen))
		out := make([]byte, int(outChunkLen))
		copy(out, src)
		return out, nil
	case -6: // STREAM_DONE
		return nil, ErrStreamDone
	case -1: // NULL
		return nil, ErrStreamDone
	default:
		return nil, fmt.Errorf("net_rpc_request_stream_next returned %d", int(code))
	}
}

// ResponseSinkSend is the Go-side view of an outbound duplex
// response sink. The duplex handler's callback receives a
// *ResponseSinkSend and pushes response chunks via Send. Same
// lifetime contract as *RequestStreamRecv.
type ResponseSinkSend struct {
	handle *C.RpcResponseSinkHandleC
	// Same gate as RequestStreamRecv. Send never parks (try_send), so
	// retiring only has to wait for an in-flight Send to leave.
	gate serverHandleGate
}

// retire is called by the trampoline once the handler has returned.
func (s *ResponseSinkSend) retire() { s.gate.retire(nil) }

// Send emits one response chunk. Non-blocking — the SDK's
// underlying try_send drops on overflow. Returns ErrStreamDone
// only if the sink has already been torn down (caller cancelled
// mid-stream).
func (s *ResponseSinkSend) Send(body []byte) error {
	if s == nil || s.handle == nil || !s.gate.enter() {
		return ErrStreamDone
	}
	defer s.gate.leave()
	cBody, freeBody := bytesToCBytes(body)
	defer freeBody()
	code := C.net_rpc_response_sink_send(s.handle, cBody.ptr, cBody.len)
	switch code {
	case 0:
		return nil
	case -6:
		return ErrStreamDone
	case -1:
		return ErrStreamDone
	default:
		return fmt.Errorf("net_rpc_response_sink_send returned %d", int(code))
	}
}

// ClientStreamingHandler is the user-facing signature for a
// client-streaming nRPC handler. Drains the request stream,
// returns one terminal response body (or an error). Errors are
// surfaced to the caller as Application(NRPC_TYPED_HANDLER_ERROR)
// per the typed-handler contract.
type ClientStreamingHandler func(stream *RequestStreamRecv) ([]byte, error)

// DuplexHandler is the user-facing signature for a duplex nRPC
// handler. Drains the request stream AND emits response chunks
// via the sink. Returns nil for clean close, an error otherwise.
type DuplexHandler func(stream *RequestStreamRecv, sink *ResponseSinkSend) error

// StreamingHandler is the user-facing signature for a server-
// streaming nRPC handler. Reads the request body once, emits zero-
// or-more response chunks via the sink, returns nil on clean close
// (substrate emits the terminal frame at that point) or an error.
type StreamingHandler func(req []byte, sink *ResponseSinkSend) error

var (
	clientStreamingDispatcherOnce sync.Once
	duplexDispatcherOnce          sync.Once
	streamingDispatcherOnce       sync.Once
)

func registerClientStreamingDispatcher() {
	clientStreamingDispatcherOnce.Do(func() {
		// The deallocator must be registered first — see
		// callback_free.go.
		registerCallbackFree()
		if code := C.net_rpc_set_client_streaming_handler_dispatcher(
			(C.RpcClientStreamingHandlerFn)(C.go_net_rpc_client_streaming_trampoline),
		); code != 0 {
			panic(fmt.Sprintf(
				"net: libnet refused the client-streaming handler dispatcher (code %d); this Go "+
					"wrapper and libnet disagree about callback-buffer "+
					"ownership", int(code)))
		}
	})
}

func registerDuplexDispatcher() {
	duplexDispatcherOnce.Do(func() {
		// The deallocator must be registered first — see
		// callback_free.go.
		registerCallbackFree()
		if code := C.net_rpc_set_duplex_handler_dispatcher(
			(C.RpcDuplexHandlerFn)(C.go_net_rpc_duplex_trampoline),
		); code != 0 {
			panic(fmt.Sprintf(
				"net: libnet refused the duplex handler dispatcher (code %d); this Go "+
					"wrapper and libnet disagree about callback-buffer "+
					"ownership", int(code)))
		}
	})
}

//export go_net_rpc_client_streaming_trampoline
func go_net_rpc_client_streaming_trampoline(
	handlerID C.uint64_t,
	requestStream *C.RpcRequestStreamHandleC,
	outRespPtr **C.uint8_t,
	outRespLen *C.size_t,
	outErr **C.char,
) C.int {
	val, ok := handlerRegistry.Load(uint64(handlerID))
	if !ok {
		writeCError(outErr, fmt.Sprintf("no client-streaming handler registered for id %d", uint64(handlerID)))
		return -1
	}
	handler, ok := val.(ClientStreamingHandler)
	if !ok {
		writeCError(outErr, fmt.Sprintf("handler id %d is not a ClientStreamingHandler", uint64(handlerID)))
		return -1
	}
	stream := &RequestStreamRecv{handle: requestStream}
	resp, err := safeCallClientStreamingHandler(handler, stream)
	// Invalidate the wrapper BEFORE returning to Rust — anything
	// the handler captured into a goroutine will now see
	// ErrStreamDone on Recv instead of dereferencing the C handle
	// that Rust is about to free.
	stream.retire()
	if err != nil {
		writeCError(outErr, err.Error())
		return -1
	}
	if len(resp) == 0 {
		*outRespPtr = nil
		*outRespLen = 0
		return 0
	}
	cBuf := C.malloc(C.size_t(len(resp)))
	if cBuf == nil {
		writeCError(outErr, "C.malloc returned NULL for response buffer")
		return -1
	}
	C.memmove(cBuf, unsafe.Pointer(&resp[0]), C.size_t(len(resp)))
	*outRespPtr = (*C.uint8_t)(cBuf)
	*outRespLen = C.size_t(len(resp))
	return 0
}

func safeCallClientStreamingHandler(h ClientStreamingHandler, s *RequestStreamRecv) (resp []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("nrpc client-streaming handler panicked: %v", r)
		}
	}()
	return h(s)
}

//export go_net_rpc_duplex_trampoline
func go_net_rpc_duplex_trampoline(
	handlerID C.uint64_t,
	requestStream *C.RpcRequestStreamHandleC,
	responseSink *C.RpcResponseSinkHandleC,
	outErr **C.char,
) C.int {
	val, ok := handlerRegistry.Load(uint64(handlerID))
	if !ok {
		writeCError(outErr, fmt.Sprintf("no duplex handler registered for id %d", uint64(handlerID)))
		return -1
	}
	handler, ok := val.(DuplexHandler)
	if !ok {
		writeCError(outErr, fmt.Sprintf("handler id %d is not a DuplexHandler", uint64(handlerID)))
		return -1
	}
	stream := &RequestStreamRecv{handle: requestStream}
	sink := &ResponseSinkSend{handle: responseSink}
	err := safeCallDuplexHandler(handler, stream, sink)
	// Invalidate BOTH wrappers before returning — Rust is about
	// to free the underlying handles, and any goroutine the
	// handler spawned that captured them must see ErrStreamDone
	// on subsequent Recv / Send instead of UAF.
	stream.retire()
	sink.retire()
	if err != nil {
		writeCError(outErr, err.Error())
		return -1
	}
	return 0
}

func safeCallDuplexHandler(h DuplexHandler, s *RequestStreamRecv, sk *ResponseSinkSend) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("nrpc duplex handler panicked: %v", r)
		}
	}()
	return h(s, sk)
}

func registerStreamingDispatcher() {
	streamingDispatcherOnce.Do(func() {
		// The deallocator must be registered first — see
		// callback_free.go.
		registerCallbackFree()
		if code := C.net_rpc_set_streaming_handler_dispatcher(
			(C.RpcStreamingHandlerFn)(C.go_net_rpc_streaming_trampoline),
		); code != 0 {
			panic(fmt.Sprintf(
				"net: libnet refused the server-streaming handler dispatcher (code %d); this Go "+
					"wrapper and libnet disagree about callback-buffer "+
					"ownership", int(code)))
		}
	})
}

//export go_net_rpc_streaming_trampoline
func go_net_rpc_streaming_trampoline(
	handlerID C.uint64_t,
	reqPtr *C.uint8_t,
	reqLen C.size_t,
	responseSink *C.RpcResponseSinkHandleC,
	outErr **C.char,
) C.int {
	val, ok := handlerRegistry.Load(uint64(handlerID))
	if !ok {
		writeCError(outErr, fmt.Sprintf("no streaming handler registered for id %d", uint64(handlerID)))
		return -1
	}
	handler, ok := val.(StreamingHandler)
	if !ok {
		writeCError(outErr, fmt.Sprintf("handler id %d is not a StreamingHandler", uint64(handlerID)))
		return -1
	}
	// Copy the request body — the Rust-owned buffer's lifetime is
	// bounded by this dispatcher call. `goBytesChecked` rejects an
	// oversized inbound length rather than truncating via C.int.
	req, okLen := goBytesChecked(reqPtr, reqLen)
	if !okLen {
		writeCError(outErr, fmt.Sprintf("streaming request body length %d exceeds the maximum", uint64(reqLen)))
		return -1
	}
	sink := &ResponseSinkSend{handle: responseSink}
	err := safeCallStreamingHandler(handler, req, sink)
	// Invalidate the sink wrapper before returning — Rust is about
	// to free the underlying handle.
	sink.retire()
	if err != nil {
		writeCError(outErr, err.Error())
		return -1
	}
	return 0
}

func safeCallStreamingHandler(h StreamingHandler, req []byte, sk *ResponseSinkSend) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("nrpc streaming handler panicked: %v", r)
		}
	}()
	return h(req, sk)
}

// ServeStreaming registers a server-streaming handler for
// `service`. Same pre-registration discipline as Serve / ServeDuplex.
func (r *MeshRpc) ServeStreaming(service string, handler StreamingHandler) (*ServeHandle, error) {
	return r.ServeStreamingWithOptions(service, handler, ServeOptions{})
}

// ServeStreamingWithOptions is the variant of ServeStreaming that
// accepts a per-handler timeout.
func (r *MeshRpc) ServeStreamingWithOptions(service string, handler StreamingHandler, opts ServeOptions) (*ServeHandle, error) {
	if handler == nil {
		return nil, errors.New("net.ServeStreaming: handler must be non-nil")
	}
	registerStreamingDispatcher()
	hID := uint64(C.net_rpc_reserve_handler_id())
	handlerRegistry.Store(hID, handler)
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	timeoutMs := serveTimeoutMs(opts.HandlerTimeout)
	var outErr *C.char
	var handle *C.ServeHandleC
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		if opts.CheckRequests || opts.CheckReplies {
			handle = C.net_rpc_serve_streaming_validated(
				h,
				(*C.char)(cService.ptr), cService.len,
				C.uint64_t(hID),
				C.uint64_t(timeoutMs),
				checkFlag(opts.CheckRequests),
				checkFlag(opts.CheckReplies),
				&outErr,
			)
			return
		}
		handle = C.net_rpc_serve_streaming(
			h,
			(*C.char)(cService.ptr), cService.len,
			C.uint64_t(hID),
			C.uint64_t(timeoutMs),
			&outErr,
		)
	}); err != nil {
		handlerRegistry.Delete(hID)
		return nil, err
	}
	if handle == nil {
		handlerRegistry.Delete(hID)
		msg := readCError(outErr)
		if strings.Contains(msg, "already serving") {
			return nil, fmt.Errorf("%w: %s", ErrAlreadyServing, msg)
		}
		return nil, fmt.Errorf("serve_streaming failed: %s", msg)
	}
	sh := &ServeHandle{rpc: r, handle: handle, handlerID: hID}
	runtime.SetFinalizer(sh, (*ServeHandle).finalize)
	return sh, nil
}

// ServeClientStream registers a client-streaming handler for
// `service`. Same pre-registration discipline as Serve — the
// callable is inserted into the registry BEFORE crossing the
// FFI, so an early-arriving request always finds it.
func (r *MeshRpc) ServeClientStream(service string, handler ClientStreamingHandler) (*ServeHandle, error) {
	return r.ServeClientStreamWithOptions(service, handler, ServeOptions{})
}

// ServeClientStreamWithOptions is the variant of ServeClientStream
// that accepts a per-handler timeout.
func (r *MeshRpc) ServeClientStreamWithOptions(service string, handler ClientStreamingHandler, opts ServeOptions) (*ServeHandle, error) {
	if handler == nil {
		return nil, errors.New("net.ServeClientStream: handler must be non-nil")
	}
	if err := refuseChecks(opts, "net.ServeClientStream"); err != nil {
		return nil, err
	}
	registerClientStreamingDispatcher()
	hID := uint64(C.net_rpc_reserve_handler_id())
	handlerRegistry.Store(hID, handler)
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	timeoutMs := serveTimeoutMs(opts.HandlerTimeout)
	var outErr *C.char
	var handle *C.ServeHandleC
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		handle = C.net_rpc_serve_client_stream(
			h,
			(*C.char)(cService.ptr), cService.len,
			C.uint64_t(hID),
			C.uint64_t(timeoutMs),
			&outErr,
		)
	}); err != nil {
		handlerRegistry.Delete(hID)
		return nil, err
	}
	if handle == nil {
		handlerRegistry.Delete(hID)
		msg := readCError(outErr)
		if strings.Contains(msg, "already serving") {
			return nil, fmt.Errorf("%w: %s", ErrAlreadyServing, msg)
		}
		return nil, fmt.Errorf("serve_client_stream failed: %s", msg)
	}
	sh := &ServeHandle{rpc: r, handle: handle, handlerID: hID}
	runtime.SetFinalizer(sh, (*ServeHandle).finalize)
	return sh, nil
}

// ServeDuplex registers a duplex handler for `service`.
func (r *MeshRpc) ServeDuplex(service string, handler DuplexHandler) (*ServeHandle, error) {
	return r.ServeDuplexWithOptions(service, handler, ServeOptions{})
}

// ServeDuplexWithOptions is the variant of ServeDuplex that
// accepts a per-handler timeout.
func (r *MeshRpc) ServeDuplexWithOptions(service string, handler DuplexHandler, opts ServeOptions) (*ServeHandle, error) {
	if handler == nil {
		return nil, errors.New("net.ServeDuplex: handler must be non-nil")
	}
	if err := refuseChecks(opts, "net.ServeDuplex"); err != nil {
		return nil, err
	}
	registerDuplexDispatcher()
	hID := uint64(C.net_rpc_reserve_handler_id())
	handlerRegistry.Store(hID, handler)
	cService := stringToCBytes(service)
	defer C.free(cService.ptr)
	timeoutMs := serveTimeoutMs(opts.HandlerTimeout)
	var outErr *C.char
	var handle *C.ServeHandleC
	if err := r.withHandle(func(h *C.MeshRpcHandle) {
		handle = C.net_rpc_serve_duplex(
			h,
			(*C.char)(cService.ptr), cService.len,
			C.uint64_t(hID),
			C.uint64_t(timeoutMs),
			&outErr,
		)
	}); err != nil {
		handlerRegistry.Delete(hID)
		return nil, err
	}
	if handle == nil {
		handlerRegistry.Delete(hID)
		msg := readCError(outErr)
		if strings.Contains(msg, "already serving") {
			return nil, fmt.Errorf("%w: %s", ErrAlreadyServing, msg)
		}
		return nil, fmt.Errorf("serve_duplex failed: %s", msg)
	}
	sh := &ServeHandle{rpc: r, handle: handle, handlerID: hID}
	runtime.SetFinalizer(sh, (*ServeHandle).finalize)
	return sh, nil
}

// =====================================================================
// Shared-handle constructors for the org surface (net_org_call_*).
//
// net_org_call_streaming / _client_stream / _duplex return the SAME C
// handle types this file's methods drive and free (§4.4: one libnet, one
// handle vocabulary), but the pointers arrive through org.go's cgo
// preamble, whose opaque typedefs are per-translation-unit Go types. They
// cross as unsafe.Pointer and are re-typed HERE, where the C namespace
// that owns the handles lives — the same convention
// newOrgServeHandleFromPtr uses in the other direction.
//
// The wrapped calls carry orgErrors = true (their out_err speaks the
// `org:` wire — see parseStreamError) and no *MeshRpc pin: the owning
// OrgClient is their surface and the C handle owns everything the stream
// needs. Callers (org.go) pass the wake hook of the cancel token the call
// was opened with (OrgClient.reserveStreamCancel) and spawn the same
// spawnCtxCancelWatcher teardown the public constructors do, so ctx-cancel
// / Close / finalizer semantics, waking an op parked in native code
// included, are literally the same methods.
//
// SetFinalizer rather than runtime.AddCleanup BY NECESSITY, not habit:
// the teardown is the object's own Close(), which reads object fields to
// cancel and join the ctx-cancel watcher — and AddCleanup's callback must
// NOT receive the object (its argument is what keeps the cleanup from
// pinning the object forever). The public constructors above use the same
// mechanism for the same reason; one type, one teardown.
// =====================================================================

// newRpcStreamFromOrg wraps a handle minted by net_org_call_streaming.
func newRpcStreamFromOrg(p unsafe.Pointer, sc *streamCancel) *RpcStream {
	handle := (*C.RpcStreamHandleC)(p)
	guard := newStreamHandleGuard(func() {
		C.net_rpc_stream_close(handle)
		C.net_rpc_stream_free(handle)
		sc.release()
	})
	guard.wake = sc.wakeHook()
	stream := &RpcStream{
		handle:    handle,
		callID:    uint64(C.net_rpc_stream_call_id(handle)),
		guard:     guard,
		orgErrors: true,
	}
	runtime.SetFinalizer(stream, (*RpcStream).finalize)
	return stream
}

// newClientStreamCallFromOrg wraps a handle minted by
// net_org_call_client_stream.
func newClientStreamCallFromOrg(p unsafe.Pointer, sc *streamCancel) *ClientStreamCall {
	handle := (*C.ClientStreamCallHandleC)(p)
	guard := newStreamHandleGuard(func() {
		C.net_rpc_client_stream_free(handle)
		sc.release()
	})
	guard.wake = sc.wakeHook()
	call := &ClientStreamCall{
		handle:    handle,
		callID:    uint64(C.net_rpc_client_stream_call_id(handle)),
		guard:     guard,
		orgErrors: true,
	}
	runtime.SetFinalizer(call, (*ClientStreamCall).finalize)
	return call
}

// newDuplexCallFromOrg wraps a handle minted by net_org_call_duplex.
func newDuplexCallFromOrg(p unsafe.Pointer, sc *streamCancel) *DuplexCall {
	handle := (*C.DuplexCallHandleC)(p)
	guard := newStreamHandleGuard(func() {
		C.net_rpc_duplex_free(handle)
		sc.release()
	})
	guard.wake = sc.wakeHook()
	call := &DuplexCall{
		handle:    handle,
		callID:    uint64(C.net_rpc_duplex_call_id(handle)),
		guard:     guard,
		sc:        sc,
		orgErrors: true,
	}
	runtime.SetFinalizer(call, (*DuplexCall).finalize)
	return call
}

// newRequestStreamRecvFromPtr wraps a per-call request-stream handle the
// org shape dispatchers borrowed across one callback. Same
// lifetime contract as the nRPC trampolines' wrappers: bounded by the
// callback; the org trampoline retires the wrapper (serverHandleGate) before returning.
func newRequestStreamRecvFromPtr(p unsafe.Pointer) *RequestStreamRecv {
	return &RequestStreamRecv{handle: (*C.RpcRequestStreamHandleC)(p)}
}

// newResponseSinkSendFromPtr wraps a per-call response-sink handle the org
// shape dispatchers borrowed across one callback.
func newResponseSinkSendFromPtr(p unsafe.Pointer) *ResponseSinkSend {
	return &ResponseSinkSend{handle: (*C.RpcResponseSinkHandleC)(p)}
}
