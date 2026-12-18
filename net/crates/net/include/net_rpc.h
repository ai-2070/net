/*
 * net_rpc.h — C SDK header for the nRPC C ABI.
 *
 * One of twelve headers, all resolving against a single shared library.
 * Mirrors the layout of `net.h` / `net.go.h` next to it. The Go binding's
 * `go/mesh_rpc.go` cgo include block has been the de-facto contract for
 * non-Go consumers since v0.10; this file is the canonical drop-in for
 * C / C++ / Zig / Swift / Java JNI / etc.
 *
 * These symbols are compiled into `libnet`. `bindings/go/rpc-ffi` is an
 * rlib linked into it and emits no library of its own — there is no
 * `libnet_rpc` to build or link, and there has not been since the
 * one-library consolidation.
 *
 * # Build
 *
 *   cargo build --release -p net-ffi
 *
 *   Linux:   target/release/libnet.so
 *   macOS:   target/release/libnet.dylib
 *   Windows: target/release/net.dll  (+ net.dll.lib import library)
 *
 * # Link
 *
 *   gcc -o app app.c -L target/release -lnet -lpthread -ldl -lm
 *
 * Link `-lnet` and nothing else. Net used to ship one cdylib per surface,
 * and each embedded its own copy of the core — so linking two put two
 * copies of the core's statics in one process, including the registry
 * `parking_lot` uses to track blocked threads. That made a lock
 * releasable without waking its waiter. There is no second `-l` to add.
 *
 * # ABI versioning
 *
 * Call `net_rpc_abi_version()` at process init and refuse to
 * load on mismatch. Version `0x0001` covers Phase B5 (lifecycle
 * + unary call / call_service / serve / find_service_nodes) plus
 * Phase B6 (streaming + cancellation token).
 *
 * # Handle model
 *
 * Every Rust object that crosses the FFI is a heap-allocated
 * `Box` handed back as `*mut T`. The caller owns the pointer and
 * MUST call the matching `_free` exactly once. Idempotent on NULL.
 *
 * # Error model
 *
 * `int` return codes — `NET_RPC_OK` (0) on success, negative
 * on failure. Structured detail (an `<kind>: <message>` string,
 * e.g. `"timeout: deadline exceeded after 5000 ms"`) is written
 * to the `out_err` out-param when present. Caller frees the
 * message via `net_rpc_free_cstring`.
 *
 * Stable error-message kinds (the prefix before the first ':'):
 *
 *   no_route         — no node advertises the requested service
 *   timeout          — call exceeded its deadline
 *   server_error     — handler returned a typed error status
 *                      (`status=0xNNNN message=…`)
 *   transport        — wire-level failure (peer dropped, disconnect)
 *   codec_encode     — request body failed to encode
 *   codec_decode     — response body failed to decode
 *   capability_denied — the target's capability gate refused the call
 *   cancelled        — call cancelled via net_rpc_cancel_call
 *
 * The Go binding's `parseRpcError` re-prefixes these with `nrpc:`
 * for end-user error strings; non-Go consumers SHOULD do the same
 * for cross-binding error-message parity.
 *
 * # Tokio runtime
 *
 * The crate owns a lazy `OnceLock<Arc<Runtime>>` for blocking
 * into the SDK's async surface. The Go consumer wraps each call
 * in a goroutine for concurrency; non-Go consumers pick whatever
 * threading discipline matches their language.
 */

#ifndef NET_RPC_H
#define NET_RPC_H

#include <stdint.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/* =========================================================================
 * ABI version
 * ========================================================================= */

/* ABI version stamp — bumped on any breaking change to this
 * surface (signature changes, error-code re-numbering, opaque-
 * struct layout shifts, semantic shifts in lifetime contracts).
 * Consumers SHOULD compare against their compiled-in expected
 * version at process init and refuse to load a mismatch.
 *
 *   0x0001 — initial release: lifecycle + unary call /
 *            call_service / find_service_nodes / serve / serve
 *            handle plus streaming (call_streaming, stream_next,
 *            stream_grant, stream_close, stream_free) and
 *            cancellation tokens.
 *   0x0002 — Phase 2 of NRPC_BINDINGS_PLAN: adds the client-
 *            streaming caller-side surface
 *            (net_rpc_call_client_stream, _client_stream_send,
 *            _client_stream_finish, _client_stream_free,
 *            _client_stream_call_id) plus the duplex caller-side
 *            surface (net_rpc_call_duplex, _duplex_send,
 *            _duplex_finish_sending, _duplex_next, _duplex_into_split,
 *            _duplex_sink_send / _sink_finish / _sink_free,
 *            _duplex_stream_next / _stream_free,
 *            _duplex_*_call_id, _duplex_free). Server-side
 *            handlers ship in B8-5. ADDITIVE: every 0x0001 function
 *            keeps identical signature + semantics, so a 0x0001
 *            consumer compiled against a 0x0002 library still works.
 *   0x0003 — server-side streaming handlers + the observer
 *            snapshot surface. Additive.
 *   0x0004 — BREAKING. `net_rpc_reserve_cancel_token` and
 *            `net_rpc_cancel_call` gain a leading `MeshRpcHandle*`
 *            so cancellation routes through the substrate's
 *            per-mesh CancelRegistry, which is what makes
 *            mid-stream cancel work uniformly across every
 *            streaming shape. Every consumer must update both
 *            signatures and rebuild.
 *
 * This header sat at 0x0002 while the implementation was 0x0004,
 * declaring both cancellation functions without their handle
 * argument. A consumer compiled against it passed whatever was in
 * the first register as a mesh pointer. */
#define NET_RPC_ABI_VERSION 0x0004

uint32_t net_rpc_abi_version(void);

/* Returns 0 (NET_RPC_OK) iff `net_rpc_abi_version()` EQUALS
 * `expected`. Otherwise returns NET_RPC_ERR_CALL_FAILED — letting
 * consumers wedge a hard fail at process init when the loaded
 * library does not match the compile-time headers.
 *
 *   if (net_rpc_check_abi_version(NET_RPC_ABI_VERSION) != 0) {
 *       fprintf(stderr, "net_rpc: ABI version mismatch\n");
 *       abort();
 *   }
 *
 * Exact equality, not `>=`. A newer integer is not proof of
 * compatibility once a breaking signature change has landed: the
 * old `>=` check passed a stale 0x0002 header against a 0x0004
 * library whose cancellation functions had gained a leading handle
 * argument — precisely the case it existed to catch. Equality may
 * reject a future purely-additive release unnecessarily; that
 * failure is safe, and additive compatibility can be reintroduced
 * later through an explicit major/minor or supported-range
 * contract.
 *
 * Idiomatic for the cross-language bindings — they want to reject
 * a mismatched shared library before any call surface is touched. */
int net_rpc_check_abi_version(uint32_t expected);

/* =========================================================================
 * Error codes
 * ========================================================================= */

#define NET_RPC_OK                  0
#define NET_RPC_ERR_NULL           -1
#define NET_RPC_ERR_CALL_FAILED    -2
#define NET_RPC_ERR_ALREADY_SERVING -3
#define NET_RPC_ERR_NO_DISPATCHER  -4
#define NET_RPC_ERR_INVALID_UTF8   -5
#define NET_RPC_ERR_STREAM_DONE    -6

/* =========================================================================
 * Opaque handle types
 * ========================================================================= */

typedef struct MeshRpcHandle              MeshRpcHandle;
typedef struct ServeHandleC               ServeHandleC;
typedef struct RpcStreamHandleC           RpcStreamHandleC;
/* ABI 0x0002 — client-streaming caller-side handle. */
typedef struct ClientStreamCallHandleC    ClientStreamCallHandleC;
/* ABI 0x0002 — duplex caller-side handles. The "combined" form
 * `DuplexCallHandleC` exposes both send + receive; `into_split`
 * peels it into independent `DuplexSinkHandleC` + `DuplexStreamHandleC`
 * for the encoder-task + decoder-task pattern. */
typedef struct DuplexCallHandleC          DuplexCallHandleC;
typedef struct DuplexSinkHandleC          DuplexSinkHandleC;
typedef struct DuplexStreamHandleC        DuplexStreamHandleC;

/* =========================================================================
 * Free helpers
 * ========================================================================= */

/* Free a CString returned out-of-band (e.g. an `out_err` message
 * from `net_rpc_call`). Idempotent on NULL. */
void net_rpc_free_cstring(char* s);

/* Free a response-body buffer returned via `out_resp_ptr` /
 * `out_chunk_ptr` from `net_rpc_call` / `_call_service` /
 * `_stream_next`. Idempotent on NULL or zero-length.
 *
 * Layout invariant: every site that hands a buffer out does so
 * via `Box<[u8]>::into_raw`, whose layout is `(ptr, len)` with
 * `cap == len` baked in. Pass the SAME `len` you received. */
void net_rpc_response_free(uint8_t* ptr, size_t len);

/* Free an array of u64 node ids returned by
 * `net_rpc_find_service_nodes`. Idempotent on NULL or zero. */
void net_rpc_find_service_nodes_free(uint64_t* ptr, size_t count);

/* =========================================================================
 * Lifecycle
 * ========================================================================= */

/* Build a new MeshRpc from an `Arc<MeshNode>` cloned via
 * `net_mesh_arc_clone` (defined in the main `libnet` cdylib —
 * see `net.h` / `net.go.h`).
 *
 * Ownership: `node_arc` is CONSUMED on success — the MeshRpc
 * takes the Arc content via `Box::from_raw`. Caller MUST NOT
 * free `node_arc` after a successful call. On NULL input the
 * pointer is left intact. */
MeshRpcHandle* net_rpc_new(void* node_arc);

/* Free a MeshRpc handle. The underlying MeshNode stays alive so
 * long as another `Arc` to it is held. Idempotent on NULL. */
void net_rpc_free(MeshRpcHandle* handle);

/* Diagnostic accessor — monotonic id of this MeshRpc. */
uint64_t net_rpc_id(const MeshRpcHandle* handle);

/* =========================================================================
 * Cancellation
 *
 * Cancellation tokens are reserved BEFORE the call, then passed
 * to `net_rpc_call` / `_call_service`. A parallel
 * `net_rpc_cancel_call(handle, token)` from another thread aborts
 * the in-flight future — the SDK fires CANCEL on the wire, the
 * call returns a `cancelled:` error. Reserving up-front closes
 * the "cancel arrives before registration" race: a token MUST
 * be reserved before the call starts, otherwise cancel is a
 * no-op.
 *
 * Pass `0` for `cancel_token` to opt out of cancellation. Tokens
 * are monotonic from 1 and never reused.
 * ========================================================================= */

/* Both take the MeshRpcHandle* as of ABI 0x0004, so the token
 * routes through that mesh's CancelRegistry. Reserve and cancel
 * must use the SAME handle. */
uint64_t net_rpc_reserve_cancel_token(MeshRpcHandle* handle);
void     net_rpc_cancel_call(MeshRpcHandle* handle, uint64_t token);

/* =========================================================================
 * Handler dispatcher (consumer-side trampoline)
 *
 * Consumer registers ONE process-wide trampoline at init via
 * `net_rpc_set_handler_dispatcher`. Subsequent `net_rpc_serve`
 * calls allocate a `handler_id` (via `net_rpc_reserve_handler_id`)
 * and pass it to serve; on incoming requests Rust invokes the
 * trampoline with that id, the consumer looks up its callback
 * in its own registry, runs it, returns the response bytes.
 *
 * Pre-registration is load-bearing: the consumer MUST insert its
 * callback into its registry under the reserved id BEFORE
 * calling `net_rpc_serve`. A request landing between `serve`
 * returning and the consumer's `Store` would otherwise hit an
 * empty registry slot.
 *
 * Response-buffer ownership: the consumer allocates the response
 * (and any `out_err` string) with its own allocator. Rust copies
 * the bytes, then releases the consumer's buffer through the
 * deallocator registered with net_rpc_set_callback_free (below),
 * never with a free() of its own.
 * ========================================================================= */

typedef int (*RpcHandlerFn)(
    uint64_t handler_id,
    const uint8_t* req_ptr,
    size_t req_len,
    uint8_t** out_resp_ptr,
    size_t* out_resp_len,
    char** out_err);

/* Register the deallocator for buffers the handler callbacks
 * allocate. MUST be called before any dispatcher registration.
 *
 * A handler returns its response (and error string) in memory it
 * allocated. This library copies the bytes out and then has to release
 * them — and on Windows it cannot, because each module carries its own
 * CRT heap and freeing across that boundary corrupts it. Confirmed
 * under Application Verifier: StopCode 0x6, "using wrong heap", on a
 * block that was exactly a handler response.
 *
 * So the allocator supplies the release. Pass a function that frees
 * with the same allocator your handlers use.
 *
 * Idempotent first-call-wins. Returns 0 on success, -1 for NULL. */
typedef void (*RpcCallbackFreeFn)(void* ptr);

int net_rpc_set_callback_free(RpcCallbackFreeFn free_fn);

/* Idempotent first-call-wins. The Go binding calls this once in
 * its package init; non-Go consumers do the same at startup.
 *
 * Returns 0 on success, or -1 on every platform if
 * net_rpc_set_callback_free has not been called: without it this
 * library has no way to release a handler's buffers (and on Windows
 * freeing them itself would corrupt another module's CRT heap), so it
 * refuses here rather than leak or corrupt at the first call. */
int net_rpc_set_handler_dispatcher(RpcHandlerFn dispatcher);

/* Reserve the next monotonic handler id without registering
 * anything. The consumer stores its callback in its registry
 * under this id, THEN calls `net_rpc_serve` with the same id.
 * Unused reservations are harmless. */
uint64_t net_rpc_reserve_handler_id(void);

/* =========================================================================
 * Unary calls
 * ========================================================================= */

/* Direct-addressed unary call. Blocks the calling thread via the
 * shared tokio runtime; consumers that want concurrency wrap in
 * a thread / goroutine / etc.
 *
 * Inputs:
 *   - `handle`           — MeshRpc handle from net_rpc_new.
 *   - `target_node_id`   — explicit destination.
 *   - `service_ptr/_len` — UTF-8 service name (no NUL required).
 *   - `req_ptr/_len`     — request body bytes (NULL+0 = empty).
 *   - `deadline_ms`      — absolute-deadline cap; 0 = no deadline.
 *   - `cancel_token`     — token from net_rpc_reserve_cancel_token,
 *                          or 0 to opt out.
 *
 * On success: writes `(out_resp_ptr, out_resp_len)`, returns
 * NET_RPC_OK. Caller frees buffer via net_rpc_response_free.
 *
 * On failure: writes `<kind>: <message>` to `out_err` (caller
 * frees via net_rpc_free_cstring), returns
 * NET_RPC_ERR_CALL_FAILED. */
int net_rpc_call(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint64_t cancel_token,
    uint8_t** out_resp_ptr, size_t* out_resp_len,
    char** out_err);

/* Service-discovery unary call. Same semantics as net_rpc_call
 * but resolves `service` against the local capability index
 * instead of taking an explicit target. Returns `no_route` in
 * `out_err` when no node advertises the service. */
int net_rpc_call_service(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint64_t cancel_token,
    uint8_t** out_resp_ptr, size_t* out_resp_len,
    char** out_err);

/* =========================================================================
 * Header-bearing call variants (Phase 9b end-to-end)
 *
 * The legacy net_rpc_call / _call_service / _call_streaming
 * don't take request headers. These three additive variants
 * accept a (headers, count) pair and forward it to the inner
 * `CallOptions::request_headers`. Predicate-pushdown via the
 * `net-where:` header (built by `net_predicate_to_where_header`
 * in net.go.h) traverses the FFI through these variants.
 *
 * Header buffers are referenced for the call's duration only —
 * Rust copies into owned (String, Vec<u8>) before dispatching,
 * so the C consumer can release / reuse the memory once the
 * function returns. NULL headers_ptr with header_count=0 is
 * equivalent to the legacy variant.
 *
 * Header NAMES must be valid UTF-8 (the substrate uses lowercase
 * `cyberdeck-*` / `nrpc-*` convention but doesn't enforce a
 * format beyond the MAX_RPC_HEADER_NAME_LEN cap). VALUES are
 * opaque bytes — any encoding the receiving handler agrees on.
 * ========================================================================= */

/* FFI-side request-header descriptor. Consumer allocates an
 * array of these, fills each entry with slices it owns, and
 * passes (array, count) to a `_with_headers` variant. */
typedef struct {
    const char* name_ptr;
    size_t      name_len;
    const uint8_t* value_ptr;
    size_t      value_len;
} net_rpc_header_t;

/* `net_rpc_call` plus request headers. */
int net_rpc_call_with_headers(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint64_t cancel_token,
    const net_rpc_header_t* headers_ptr,
    size_t header_count,
    uint8_t** out_resp_ptr, size_t* out_resp_len,
    char** out_err);

/* `net_rpc_call_service` plus request headers. */
int net_rpc_call_service_with_headers(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint64_t cancel_token,
    const net_rpc_header_t* headers_ptr,
    size_t header_count,
    uint8_t** out_resp_ptr, size_t* out_resp_len,
    char** out_err);

/* `net_rpc_call_streaming` plus request headers. */
int net_rpc_call_streaming_with_headers(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint32_t stream_window,
    const net_rpc_header_t* headers_ptr,
    size_t header_count,
    RpcStreamHandleC** out_stream,
    char** out_err);

/* N-16: cancellable variant of net_rpc_call_streaming. The
 * construction block_on (awaiting the peer's initial-frame ACK)
 * runs under a cancel_token-keyed AbortHandle, so a parallel
 * net_rpc_cancel_call(cancel_token) aborts mid-construction
 * rather than waiting for the stream handle to materialize. The
 * unary path got this discipline as CR-13; this is the streaming
 * sibling. cancel_token == 0 short-circuits to the original
 * non-cancellable path. */
int net_rpc_call_streaming_cancellable(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint32_t stream_window,
    uint64_t cancel_token,
    RpcStreamHandleC** out_stream,
    char** out_err);

/* N-16: cancellable variant of net_rpc_call_streaming_with_headers.
 * Same cancellation contract as net_rpc_call_streaming_cancellable. */
int net_rpc_call_streaming_with_headers_cancellable(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint32_t stream_window,
    uint64_t cancel_token,
    const net_rpc_header_t* headers_ptr,
    size_t header_count,
    RpcStreamHandleC** out_stream,
    char** out_err);

/* Capability-routed streaming call. Mirrors net_rpc_call_service
 * for target resolution + cap-auth gate; returns a stream handle
 * with the same drain semantics as net_rpc_call_streaming.
 * cancel_token != 0 routes through the substrate cancel-registry
 * like net_rpc_call_streaming_cancellable.
 *
 * Consumed by Go's net.CallToolStreaming for streaming tool
 * invocations. */
int net_rpc_call_service_streaming(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint32_t stream_window,
    uint64_t cancel_token,
    RpcStreamHandleC** out_stream,
    char** out_err);

/* All node ids advertising `nrpc:<service>` in the local
 * capability index. On success writes a heap-allocated `u64`
 * array of length `*out_count` to `*out_ptr`; caller frees via
 * net_rpc_find_service_nodes_free. Empty result writes `(NULL,
 * 0)` and still returns NET_RPC_OK — only NULL-input or non-
 * UTF-8 service names produce a negative return. */
int net_rpc_find_service_nodes(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t** out_ptr, size_t* out_count,
    char** out_err);

/* =========================================================================
 * Service descriptions
 *
 * A service announces its name and nothing else unless it is described.
 * A description crosses this boundary as JSON: an object of the declared
 * fields, an undeclared one absent.
 *
 *   {"input_schema": "<JSON Schema text>", "output_schema": "<JSON Schema
 *    text>", "codec": "json", "contract": "2"}
 *
 * What a provider announced comes back the same way, with `fingerprint`
 * (its schema fingerprint) and `whole` (whether that fingerprint matches
 * the schemas and codec held; false while part of the description has not
 * arrived yet) added. It is the provider's claim: nothing checked it.
 * ========================================================================= */

typedef struct ServiceDescriptionC ServiceDescriptionC;

/* Declare what `service` says about itself. `descriptor_json` is the JSON
 * object above; NULL or empty declares nothing. On success writes an owned
 * handle to `*out_description`. The description is announced while the
 * service is served publicly and the handle is open; describing and
 * serving are independent, and either may come first.
 *
 * Returns NET_RPC_ERR_CALL_FAILED with a message when the description is
 * malformed or over a limit, the service is already described, or this
 * node's announcement with it would be refused. */
int net_rpc_describe_service(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    const char* descriptor_json_ptr, size_t descriptor_json_len,
    ServiceDescriptionC** out_description,
    char** out_err);

/* Withdraw the description. The service keeps running, announced by name
 * alone. Idempotent, and a no-op on NULL. */
void net_rpc_service_description_close(ServiceDescriptionC* description);

/* Free the handle, withdrawing the description if it is still open.
 * Idempotent on NULL. */
void net_rpc_service_description_free(ServiceDescriptionC* description);

/* What `node_id` announces about its `service`, as a JSON object written
 * to `(*out_ptr, *out_len)`; free it with net_rpc_response_free. Writes
 * `(NULL, 0)` and returns NET_RPC_OK when the node is not known to
 * announce the service at all. */
int net_rpc_service_descriptor(
    MeshRpcHandle* handle,
    uint64_t node_id,
    const char* service_ptr, size_t service_len,
    uint8_t** out_ptr, size_t* out_len,
    char** out_err);

/* What each provider of `service` announces about it: a JSON array of
 * `{"node_id": "<decimal>", "service": {...}}` by node id, written to
 * `(*out_ptr, *out_len)`; free it with net_rpc_response_free. Providers
 * that disagree are reported as they are, never merged. The node id is a
 * string because not every JSON reader holds 64 bits in a number. */
int net_rpc_service_descriptors(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint8_t** out_ptr, size_t* out_len,
    char** out_err);

/* Every service `node_id` announces: a JSON array of
 * `{"name": "...", "service": {...}}` by name, written to
 * `(*out_ptr, *out_len)`; free it with net_rpc_response_free. */
int net_rpc_node_services(
    MeshRpcHandle* handle,
    uint64_t node_id,
    uint8_t** out_ptr, size_t* out_len,
    char** out_err);

/* The schema fingerprint of the description in `descriptor_json`: its hex
 * digits written to `(*out_ptr, *out_len)`, not NUL-terminated; free them
 * with net_rpc_response_free. Writes `(NULL, 0)` and returns NET_RPC_OK
 * when the description declares neither a schema nor a codec. Whitespace
 * and key order in the schema text do not change it. */
int net_rpc_service_schema_fingerprint(
    const char* descriptor_json_ptr, size_t descriptor_json_len,
    uint8_t** out_ptr, size_t* out_len,
    char** out_err);

/* =========================================================================
 * Optional validation against a described service
 *
 * Nothing checks a call against a service description unless asked. A
 * provider asks when it registers (net_rpc_serve_validated,
 * net_rpc_serve_streaming_validated); a caller compiles a validator once
 * and checks the bodies of its own calls with it.
 *
 * A violation a provider reports is a server error with status 0x8002 (it
 * refused the request; the handler did not run) or 0x8003 (its own reply,
 * or a stream item, broke its schema and was withheld), whose message
 * begins `net-schema-violation:request: ` or `net-schema-violation:reply: `.
 * The status alone may be an application's own; the message has to agree.
 *
 * Only JSON bodies can be checked. A schema may only refer to itself: a
 * `$ref` to a URL or a file is never fetched, and such a schema is refused.
 * ========================================================================= */

typedef struct ServiceValidatorC ServiceValidatorC;

/* `direction` for net_rpc_service_validator_check. */
#define NET_RPC_CHECK_REQUEST 0
#define NET_RPC_CHECK_REPLY   1

/* Compile the schemas a description declares for `service`. The JSON is
 * the object net_rpc_describe_service takes. On success writes an owned
 * handle to `*out_validator`; free it with net_rpc_service_validator_free.
 * Returns NET_RPC_ERR_CALL_FAILED with a message when the description
 * names a codec other than JSON or a schema cannot be used. */
int net_rpc_service_validator_compile(
    const char* service_ptr, size_t service_len,
    const char* descriptor_json_ptr, size_t descriptor_json_len,
    ServiceValidatorC** out_validator,
    char** out_err);

/* A validator compiled from what `node_id` announced about its `service`.
 * Fails with NET_RPC_ERR_CALL_FAILED when that node is not known to
 * announce the service, or when what is held of its description is not
 * whole yet. */
int net_rpc_service_validator_for(
    MeshRpcHandle* handle,
    uint64_t node_id,
    const char* service_ptr, size_t service_len,
    ServiceValidatorC** out_validator,
    char** out_err);

/* Which directions `validator` holds a schema for: bit 0 set for requests,
 * bit 1 for replies. 0 for a NULL validator. */
uint32_t net_rpc_service_validator_directions(const ServiceValidatorC* validator);

/* Check one JSON body: a request (NET_RPC_CHECK_REQUEST), or a response or
 * one item of a stream (NET_RPC_CHECK_REPLY). Returns NET_RPC_OK when it
 * matches, or when no schema is held for that direction. Returns
 * NET_RPC_ERR_CALL_FAILED with a message when it does not: `codec_encode: `
 * (a request) or `codec_decode: ` (a reply), then
 * `net-schema-violation:<direction>: ` and the detail. */
int net_rpc_service_validator_check(
    const ServiceValidatorC* validator,
    int direction,
    const uint8_t* body_ptr, size_t body_len,
    char** out_err);

/* Free a validator. Idempotent on NULL. */
void net_rpc_service_validator_free(ServiceValidatorC* validator);

/* Forward declarations for the streaming handles. These are used by the
 * function-pointer typedefs below, and without them a translation unit that
 * includes only `net_rpc.h` fails to parse ("unknown type name"): the
 * definitions live in the streaming block further down. */
typedef struct RpcRequestStreamHandleC RpcRequestStreamHandleC;
typedef struct RpcResponseSinkHandleC  RpcResponseSinkHandleC;

/* Function pointer the Go side registers via
 * net_rpc_set_streaming_handler_dispatcher. Called once per
 * inbound streaming REQUEST; handler reads the request body once
 * and pushes response chunks via the sink. Returns NET_RPC_OK on
 * clean close, non-zero with *out_err set on failure. */
typedef int (*net_rpc_streaming_handler_fn)(
    uint64_t handler_id,
    const uint8_t* req_ptr, size_t req_len,
    RpcResponseSinkHandleC* response_sink,
    char** out_err);

/* Register the process-wide streaming handler dispatcher.
 * Idempotent — first call wins. Returns 0, or -1 on Windows if
 * net_rpc_set_callback_free has not been called. */
int net_rpc_set_streaming_handler_dispatcher(
    net_rpc_streaming_handler_fn dispatcher);

/* Register a server-streaming handler for `service`. Same
 * pre-registration discipline as net_rpc_serve / net_rpc_serve_duplex —
 * caller reserves a handler_id, inserts the Go-side callable into
 * its registry under that id, THEN calls this function. Returns
 * NULL with *out_err set on failure. */
ServeHandleC* net_rpc_serve_streaming(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    char** out_err);

/* net_rpc_serve_streaming that checks bodies against the description this
 * node declared for `service` (net_rpc_describe_service, which must come
 * first): the request before the handler runs when `check_requests` is
 * nonzero, and every item before it is queued when `check_replies` is.
 * The response schema describes one item. The first item that fails is
 * withheld with every item after it, and the stream ends with status
 * 0x8003. Returns NULL with *out_err set, registering nothing, when the
 * service is not described, its description names a codec other than
 * JSON, or it has no schema for a direction asked for. */
ServeHandleC* net_rpc_serve_streaming_validated(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    int check_requests,
    int check_replies,
    char** out_err);

/* AI-tool discovery — flat list of (tool_id, version) descriptor
 * rows aggregated from the local capability fold. On success
 * writes a heap-allocated JSON-encoded array (UTF-8) to
 * (*out_json_ptr, *out_json_len); caller frees via
 * net_rpc_response_free(ptr, len). Empty fold writes the literal
 * `[]`. Each row matches the wire shape of
 * `net::adapter::net::cortex::tool::ToolDescriptor`:
 *
 *   {
 *     "tool_id": "...",
 *     "name": "...",
 *     "version": "...",
 *     "description": "...",      // optional, null when absent
 *     "input_schema": "...",     // JSON-Schema string, optional
 *     "output_schema": "...",    // optional
 *     "requires": ["..."],
 *     "estimated_time_ms": 0,
 *     "stateless": true,
 *     "streaming": false,
 *     "tags": ["..."],
 *     "node_count": 1
 *   }
 *
 * Gated on rpc-ffi's `tool` feature (default-on). */
int net_rpc_list_tools(
    const MeshRpcHandle* handle,
    uint8_t** out_json_ptr, size_t* out_json_len,
    char** out_err);

/* Event-driven watch over the same tool list. */
typedef struct ToolWatchHandleC ToolWatchHandleC;

/* Open a tool-list watch. `interval_ms == 0` is purely event-driven;
 * non-zero also re-diffs at most every `interval_ms`. The baseline is
 * taken inside this call, so the first net_rpc_watch_tools_next reports
 * the first change AFTER it; call net_rpc_list_tools for the baseline.
 * Writes the handle to *out_watch. Returns NET_RPC_OK, or
 * NET_RPC_ERR_NULL (with *out_err set) for a NULL `handle` or
 * `out_watch`. Gated on rpc-ffi's `tool` feature (default-on). */
int net_rpc_watch_tools(
    const MeshRpcHandle* handle,
    uint64_t interval_ms,
    ToolWatchHandleC** out_watch,
    char** out_err);

/* Block until the next change and write it as JSON to
 * (*out_json_ptr, *out_json_len): {"type": "added" | "removed" |
 * "node_count_changed", "descriptor": {...}}, with "prev_node_count": N
 * present only on "node_count_changed".
 * Caller frees via net_rpc_response_free(ptr, len). Returns NET_RPC_OK;
 * NET_RPC_ERR_STREAM_DONE once the watch is closed; NET_RPC_ERR_CALL_FAILED
 * with *out_err set on error. */
int net_rpc_watch_tools_next(
    ToolWatchHandleC* watch,
    uint8_t** out_json_ptr, size_t* out_json_len,
    char** out_err);

/* Close the watch: a next() blocked on another thread returns
 * NET_RPC_ERR_STREAM_DONE promptly. Idempotent on NULL or closed. The
 * handle stays valid until net_rpc_watch_tools_free. */
void net_rpc_watch_tools_close(ToolWatchHandleC* watch);

/* Free the watch handle; closes it first if needed. Idempotent on NULL.
 * No next() may be in flight on another thread. */
void net_rpc_watch_tools_free(ToolWatchHandleC* watch);

/* =========================================================================
 * Metrics
 * ========================================================================= */

/* Per-service nRPC metrics as JSON, written to (*out_json_ptr,
 * *out_json_len): {"services": [{"service", "calls_total",
 * "errors_no_route", "errors_timeout", "errors_server",
 * "errors_transport", "in_flight", "latency_sum_ns", "latency_count",
 * "latency_buckets", "handler_invocations_total", "handler_panics_total",
 * "handler_in_flight", "handler_duration_sum_ns", "handler_duration_count",
 * "handler_duration_buckets", "streaming_chunks_emitted_total",
 * "streaming_chunks_dropped_total", "capability_denied_total"}],
 * "observer_dropped_total": N} (the process-wide count of observer events
 * dropped on a full queue; see RpcObserverFn). Caller
 * frees via net_rpc_response_free(ptr, len). Returns NET_RPC_OK;
 * NET_RPC_ERR_NULL for a NULL argument; NET_RPC_ERR_CALL_FAILED with
 * *out_err set if serialising fails. */
int net_rpc_metrics_snapshot(
    const MeshRpcHandle* handle,
    uint8_t** out_json_ptr, size_t* out_json_len,
    char** out_err);

/* Process-wide count of call-observer events dropped because the
 * observer fell behind. The same number as the metrics snapshot's
 * `observer_dropped_total`, without the JSON decode. */
uint64_t net_rpc_observer_dropped_total(void);

/* =========================================================================
 * Call observer
 * ========================================================================= */

/* Discriminants for RpcCallEventC.status_kind. */
#define NET_RPC_STATUS_OK           0  /* status_message_ptr is NULL        */
#define NET_RPC_STATUS_ERROR        1  /* status_message_ptr/len: diagnostic */
#define NET_RPC_STATUS_TIMEOUT      2  /* status_message_ptr is NULL        */
#define NET_RPC_STATUS_CANCELED     3  /* status_message_ptr is NULL        */

/* Discriminants for RpcCallEventC.direction. v1 emits only OUTBOUND. */
#define NET_RPC_DIRECTION_OUTBOUND  0  /* this node made the call           */
#define NET_RPC_DIRECTION_INBOUND   1  /* reserved                          */

/* One completed call, as the observer sees it. Every pointer is borrowed
 * for the duration of the dispatcher call: copy out what you keep before
 * returning. Strings are UTF-8 and not NUL-terminated. */
typedef struct RpcCallEventC {
    uint64_t caller;                    /* node id of the calling node     */
    uint64_t callee;                    /* node id of the responding node  */
    const uint8_t* method_ptr;          /* method / service name           */
    size_t method_len;
    uint32_t latency_ms;                /* elapsed time                    */
    uint8_t status_kind;                /* one of NET_RPC_STATUS_*         */
    const uint8_t* status_message_ptr;  /* non-NULL only for STATUS_ERROR  */
    size_t status_message_len;
    uint32_t request_bytes;             /* request body size; 0 if unknown */
    uint32_t response_bytes;            /* response body size; 0 if unknown */
    uint8_t direction;                  /* one of NET_RPC_DIRECTION_*      */
    uint64_t ts_unix_ms;                /* fire time, best effort          */
} RpcCallEventC;

/* Called asynchronously, from a worker: each completed outbound call is
 * queued on a bounded channel on the dispatch path, and the worker hands
 * the queued events to this function in order. When the queue is full an
 * event is dropped, not waited for, and counted in
 * net_rpc_observer_dropped_total (and `observer_dropped_total` in the
 * metrics snapshot), so do not rely on receiving every call. Keep it cheap
 * all the same: a slow observer is what fills the queue. */
typedef void (*RpcObserverFn)(const RpcCallEventC* evt);

/* Register the process-wide observer dispatcher. First call wins; later
 * calls are ignored. */
void net_rpc_set_observer_dispatcher(RpcObserverFn observer);

/* Enable (`enabled != 0`) or clear (`enabled == 0`) the observer on one
 * MeshRpc. Returns NET_RPC_OK; NET_RPC_ERR_NULL for a NULL handle;
 * NET_RPC_ERR_NO_DISPATCHER when enabling before
 * net_rpc_set_observer_dispatcher has been called. */
int net_rpc_observer_install(const MeshRpcHandle* handle, int enabled);

/* =========================================================================
 * Serve (handler registration)
 * ========================================================================= */

/* Register a handler for `service`. Caller MUST have:
 *   1. Reserved `handler_id` via net_rpc_reserve_handler_id.
 *   2. Inserted the callback into its language-side registry
 *      under that id (so request-arrives-before-Store is
 *      impossible — see the dispatcher section above).
 *   3. Installed the trampoline via
 *      net_rpc_set_handler_dispatcher.
 *
 * `handler_timeout_ms` caps each handler invocation. `0` means
 * default 60 000 ms; `UINT64_MAX` effectively disables (not
 * recommended — a stuck handler holds a runtime worker).
 *
 * Returns: heap-allocated ServeHandle on success; NULL with an
 * error message on `out_err` on failure (e.g. service already
 * served by this MeshNode → message starts with
 * `already_serving:`). */
ServeHandleC* net_rpc_serve(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    char** out_err);

/* net_rpc_serve that checks bodies against the description this node
 * declared for `service` (net_rpc_describe_service, which must come
 * first): each request before the handler runs when `check_requests` is
 * nonzero, each reply before it is sent when `check_replies` is. A request
 * that fails is answered with status 0x8002 and the handler does not run;
 * a reply that fails is withheld and answered with 0x8003. Returns NULL
 * with *out_err set, registering nothing, when the service is not
 * described, its description names a codec other than JSON, or it has no
 * schema for a direction asked for; and as net_rpc_serve does. */
ServeHandleC* net_rpc_serve_validated(
    MeshRpcHandle* handle,
    const char* service_ptr, size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    int check_requests,
    int check_replies,
    char** out_err);

/* Diagnostic accessor — the handler_id this ServeHandle was
 * registered under. Returns 0 on NULL handle. */
uint64_t net_rpc_serve_handle_id(const ServeHandleC* handle);

/* Stop serving. Drops the inner SDK ServeHandle which
 * deregisters the handler. Idempotent: a second close is a
 * no-op. The handle struct itself is still valid until
 * net_rpc_serve_handle_free. */
void net_rpc_serve_handle_close(ServeHandleC* handle);

/* Free the handle struct. Implicitly closes if not already
 * closed. Idempotent on NULL. */
void net_rpc_serve_handle_free(ServeHandleC* handle);

/* =========================================================================
 * Streaming calls
 *
 * Construct via net_rpc_call_streaming, drain via net_rpc_stream_next,
 * grant credits via net_rpc_stream_grant, terminate via
 * net_rpc_stream_close, release via net_rpc_stream_free.
 *
 * Lifecycle invariants:
 *   - net_rpc_stream_close marks the stream done. Subsequent
 *     net_rpc_stream_next calls return NET_RPC_ERR_STREAM_DONE.
 *   - The stream auto-marks done on clean end (next returns
 *     NET_RPC_ERR_STREAM_DONE with NULL chunk) AND on mid-
 *     stream error (next returns NET_RPC_ERR_CALL_FAILED with
 *     out_err written; further calls return STREAM_DONE).
 *   - net_rpc_stream_free implicitly closes if not already
 *     closed. Always pair _new with _free.
 * ========================================================================= */

/* Direct-addressed streaming call. Constructs the underlying
 * `RpcStream` synchronously (block_on under the hood) and
 * writes an opaque handle to `*out_stream`.
 *
 * `stream_window` of 0 disables flow control (auto-grant only);
 * non-zero installs an initial credit window equal to that
 * value. */
int net_rpc_call_streaming(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr, size_t service_len,
    const uint8_t* req_ptr, size_t req_len,
    uint64_t deadline_ms,
    uint32_t stream_window,
    RpcStreamHandleC** out_stream,
    char** out_err);

/* Block until the next chunk arrives, the stream terminates,
 * OR a mid-stream error fires.
 *
 * Outcomes:
 *   - chunk available:    *out_chunk_ptr/_len set, returns
 *                         NET_RPC_OK. Caller frees buffer via
 *                         net_rpc_response_free.
 *   - clean end:          *out_chunk_ptr=NULL, *out_chunk_len=0,
 *                         returns NET_RPC_ERR_STREAM_DONE.
 *                         Subsequent calls return same code.
 *   - mid-stream error:   *out_err set with structured kind,
 *                         returns NET_RPC_ERR_CALL_FAILED. The
 *                         stream is also marked done.
 *   - close raced:        returns NET_RPC_ERR_STREAM_DONE
 *                         (close took ownership before us). */
int net_rpc_stream_next(
    RpcStreamHandleC* stream,
    uint8_t** out_chunk_ptr, size_t* out_chunk_len,
    char** out_err);

/* Explicitly grant `amount` more credits to the server's pump.
 * No-op when flow control wasn't enabled OR the stream is
 * already done. Returns NET_RPC_OK on no-op too. */
int net_rpc_stream_grant(RpcStreamHandleC* stream, uint32_t amount);

/* Diagnostic accessor — server-assigned call_id captured at
 * stream construction. Returns 0 on NULL handle. */
uint64_t net_rpc_stream_call_id(const RpcStreamHandleC* stream);

/* Cancel the stream. Sends best-effort CANCEL via the SDK's
 * Drop impl and latches the stream as done. Idempotent on NULL
 * or already-closed. */
void net_rpc_stream_close(RpcStreamHandleC* stream);

/* Free the stream handle. Implicitly closes if not already
 * closed. Idempotent on NULL. */
void net_rpc_stream_free(RpcStreamHandleC* stream);

/* =========================================================================
 * ABI 0x0002 — client-streaming caller-side surface (Phase B8-1).
 *
 * Lifecycle:
 *   net_rpc_call_client_stream(...)            -> handle (JustOpened)
 *   net_rpc_client_stream_send(handle, ...)    // 0..N times
 *   net_rpc_client_stream_finish(handle, ...)  // consumes handle's call;
 *                                              // returns terminal Resp body
 *   net_rpc_client_stream_free(handle)         // idempotent
 *
 * The initial REQUEST does NOT fly until the first send (or
 * finish for the zero-item degenerate path) — opening the call
 * just allocates the reply subscription + pending entry. See
 * net/crates/net/src/adapter/net/mesh_rpc.rs (Phase C glue) for
 * the lazy-publish details.
 * ========================================================================= */

/* Direct-addressed client-streaming call. Constructs the
 * underlying ClientStreamCallRaw via block_on (reply
 * subscription setup; no REQUEST flies yet).
 *
 * request_window of 0 disables upload-direction flow control;
 * non-zero installs an initial credit window equal to that value
 * (CallOptions::request_window_initial).
 *
 * Returns:
 *   - NET_RPC_OK; *out_handle is a fresh ClientStreamCallHandleC*.
 *     Caller frees via net_rpc_client_stream_free.
 *   - NET_RPC_ERR_NULL if handle is NULL.
 *   - NET_RPC_ERR_INVALID_UTF8 if service_ptr is NULL or non-UTF-8.
 *   - NET_RPC_ERR_CALL_FAILED on SDK error; *out_err is set. */
int net_rpc_call_client_stream(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr,
    size_t service_len,
    uint64_t deadline_ms,
    uint32_t request_window,
    ClientStreamCallHandleC** out_handle,
    char** out_err);

/* Cancellable variant of net_rpc_call_client_stream. Adds a
 * cancel_token so the construction block_on can be aborted by
 * net_rpc_cancel_call from another thread — same discipline as
 * net_rpc_call_streaming_cancellable. cancel_token == 0
 * short-circuits to the plain net_rpc_call_client_stream
 * semantics. */
int net_rpc_call_client_stream_cancellable(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr,
    size_t service_len,
    uint64_t deadline_ms,
    uint32_t request_window,
    uint64_t cancel_token,
    ClientStreamCallHandleC** out_handle,
    char** out_err);

/* Push one body chunk into the call. Encodes as the initial
 * REQUEST (first call) or as a REQUEST_CHUNK (subsequent). Awaits
 * one upload credit when flow control is opted in.
 *
 * Returns:
 *   - NET_RPC_OK on success.
 *   - NET_RPC_ERR_NULL on NULL handle.
 *   - NET_RPC_ERR_STREAM_DONE if finish already consumed the
 *     call, or if free latched it done.
 *   - NET_RPC_ERR_CALL_FAILED on transport / credit-closed
 *     errors; *out_err carries the diagnostic. */
int net_rpc_client_stream_send(
    ClientStreamCallHandleC* handle,
    const uint8_t* body_ptr,
    size_t body_len,
    char** out_err);

/* Close the upload direction (emits REQUEST_END) and await the
 * server's terminal RESPONSE. Consumes the underlying call.
 *
 * On success the response body is written to *out_body_ptr /
 * *out_body_len. Caller frees the buffer via net_rpc_response_free.
 * *out_body_len == 0 is valid (handler returned empty body).
 *
 * Returns:
 *   - NET_RPC_OK on success; *out_body_ptr / *out_body_len set.
 *   - NET_RPC_ERR_NULL on NULL handle.
 *   - NET_RPC_ERR_STREAM_DONE if finish was already called or
 *     free latched it.
 *   - NET_RPC_ERR_CALL_FAILED on any SDK error (deadline elapsed,
 *     server returned non-Ok, transport failure); *out_err
 *     carries the diagnostic. */
int net_rpc_client_stream_finish(
    ClientStreamCallHandleC* handle,
    uint8_t** out_body_ptr,
    size_t* out_body_len,
    char** out_err);

/* Diagnostic accessor — server-assigned call_id captured at
 * construction. Returns 0 on NULL handle. */
uint64_t net_rpc_client_stream_call_id(const ClientStreamCallHandleC* handle);

/* Free the client-streaming call handle. Implicitly fires CANCEL
 * via the SDK's Drop impl if finish hasn't completed. Idempotent
 * on NULL. */
void net_rpc_client_stream_free(ClientStreamCallHandleC* handle);

/* =========================================================================
 * ABI 0x0002 — duplex caller-side surface (Phase B8-2).
 *
 * Three opaque handles:
 *   - DuplexCallHandleC: combined send + receive.
 *   - DuplexSinkHandleC: send-half after into_split.
 *   - DuplexStreamHandleC: receive-half after into_split.
 *
 * Shared CANCEL semantics: the underlying SDK types share an
 * Arc<DuplexInner>. CANCEL fires only when BOTH halves drop
 * without observing the response stream's terminal frame.
 * After into_split, the original DuplexCallHandleC's inner is
 * empty and subsequent send/finish_sending/next return
 * NET_RPC_ERR_STREAM_DONE.
 * ========================================================================= */

/* Direct-addressed duplex call. Initial REQUEST carries BOTH
 * FLAG_RPC_CLIENT_STREAMING_REQUEST AND FLAG_RPC_STREAMING_RESPONSE
 * (one wire frame, both shapes active). Lazy publish — no REQUEST
 * flies until the first send.
 *
 * request_window of 0 disables upload-direction flow control;
 * non-zero installs an initial credit window. Same for
 * stream_window (response direction). */
int net_rpc_call_duplex(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr,
    size_t service_len,
    uint64_t deadline_ms,
    uint32_t request_window,
    uint32_t stream_window,
    DuplexCallHandleC** out_handle,
    char** out_err);

/* Cancellable variant of net_rpc_call_duplex. Adds a cancel_token
 * so the construction block_on (reply-subscription setup) can be
 * aborted by net_rpc_cancel_call. cancel_token == 0 short-circuits
 * to the plain net_rpc_call_duplex semantics. */
int net_rpc_call_duplex_cancellable(
    MeshRpcHandle* handle,
    uint64_t target_node_id,
    const char* service_ptr,
    size_t service_len,
    uint64_t deadline_ms,
    uint32_t request_window,
    uint32_t stream_window,
    uint64_t cancel_token,
    DuplexCallHandleC** out_handle,
    char** out_err);

/* Push one body chunk via the combined duplex handle. Awaits
 * one upload credit when flow control is opted in. */
int net_rpc_duplex_send(
    DuplexCallHandleC* handle,
    const uint8_t* body_ptr,
    size_t body_len,
    char** out_err);

/* Close the upload direction (emits REQUEST_END) but keep the
 * response stream open for subsequent _duplex_next calls. */
int net_rpc_duplex_finish_sending(DuplexCallHandleC* handle, char** out_err);

/* Pull the next response chunk. Returns NET_RPC_OK with a chunk,
 * NET_RPC_ERR_STREAM_DONE on clean end, or NET_RPC_ERR_CALL_FAILED
 * on mid-stream error. */
int net_rpc_duplex_next(
    DuplexCallHandleC* handle,
    uint8_t** out_chunk_ptr,
    size_t* out_chunk_len,
    char** out_err);

/* Split the combined handle into independent sink + stream
 * halves. Consumes the inner DuplexCallRaw — subsequent
 * send/finish_sending/next on the original handle return
 * NET_RPC_ERR_STREAM_DONE. Each half holds its own
 * Arc<DuplexInner>; CANCEL fires only when both drop. */
int net_rpc_duplex_into_split(
    DuplexCallHandleC* handle,
    DuplexSinkHandleC** out_sink,
    DuplexStreamHandleC** out_stream,
    char** out_err);

/* Diagnostic accessor. Returns 0 on NULL. */
uint64_t net_rpc_duplex_call_id(const DuplexCallHandleC* handle);

/* Free the combined duplex handle. Fires CANCEL if the call
 * hasn't cleanly closed AND both halves of into_split haven't
 * been drained. Idempotent on NULL. */
void net_rpc_duplex_free(DuplexCallHandleC* handle);

/* Sink half (post-into_split). */
int net_rpc_duplex_sink_send(
    DuplexSinkHandleC* handle,
    const uint8_t* body_ptr,
    size_t body_len,
    char** out_err);
int net_rpc_duplex_sink_finish(DuplexSinkHandleC* handle, char** out_err);
uint64_t net_rpc_duplex_sink_call_id(const DuplexSinkHandleC* handle);
void net_rpc_duplex_sink_free(DuplexSinkHandleC* handle);

/* Stream half (post-into_split). */
int net_rpc_duplex_stream_next(
    DuplexStreamHandleC* handle,
    uint8_t** out_chunk_ptr,
    size_t* out_chunk_len,
    char** out_err);
uint64_t net_rpc_duplex_stream_call_id(const DuplexStreamHandleC* handle);
void net_rpc_duplex_stream_free(DuplexStreamHandleC* handle);

/* =========================================================================
 * ABI 0x0002 — server-side handlers for client-streaming + duplex (B8-5).
 *
 * Per-call handle types handed to the Go dispatcher:
 *   - RpcRequestStreamHandleC: drain via _request_stream_next.
 *   - RpcResponseSinkHandleC:  emit via _response_sink_send (duplex).
 *
 * Both are owned by the Rust FFI; the Go dispatcher borrows them
 * for the duration of the callback and MUST NOT call any _free
 * on them.
 *
 * Two new dispatcher function-pointer types + two registration
 * helpers, separate from the unary RpcHandlerFn / DISPATCHER:
 *   - RpcClientStreamingHandlerFn returns ONE terminal Resp body.
 *   - RpcDuplexHandlerFn pushes Resp chunks via the sink and
 *     returns OK/Err. No terminal body — the substrate fold
 *     emits the terminator after the Go handler returns.
 * ========================================================================= */

/* Go-registered dispatcher signatures. */
typedef int (*RpcClientStreamingHandlerFn)(
    uint64_t handler_id,
    RpcRequestStreamHandleC* request_stream,
    uint8_t** out_resp_ptr,
    size_t* out_resp_len,
    char** out_err);

typedef int (*RpcDuplexHandlerFn)(
    uint64_t handler_id,
    RpcRequestStreamHandleC* request_stream,
    RpcResponseSinkHandleC* response_sink,
    char** out_err);

/* Both idempotent, first call wins. Return 0, or -1 on Windows if
 * net_rpc_set_callback_free has not been called. */
int net_rpc_set_client_streaming_handler_dispatcher(
    RpcClientStreamingHandlerFn dispatcher);
int net_rpc_set_duplex_handler_dispatcher(RpcDuplexHandlerFn dispatcher);

/* Pull the next request chunk inside a Go dispatcher callback.
 * Blocks the calling thread. Returns NET_RPC_OK with the chunk,
 * NET_RPC_ERR_STREAM_DONE on REQUEST_END / CANCEL, or
 * NET_RPC_ERR_NULL on NULL handle. Caller frees out_chunk_ptr
 * via net_rpc_response_free. */
int net_rpc_request_stream_next(
    RpcRequestStreamHandleC* handle,
    uint8_t** out_chunk_ptr,
    size_t* out_chunk_len);

/* Retire a request-stream handle the dispatcher is about to return.
 * Wakes a net_rpc_request_stream_next parked on it and makes every
 * later call return NET_RPC_ERR_STREAM_DONE immediately; never frees
 * (the library still frees the handle after the dispatcher returns).
 *
 * A handler that hands the stream to another thread must retire it,
 * wait until that thread can no longer access the handle (join it,
 * or otherwise ensure it will make no further call on it - an
 * in-flight next returning is not enough if the thread may call
 * again), and only then return from the dispatcher: the handle is
 * freed the moment the dispatcher returns. Idempotent. Returns NET_RPC_OK, or
 * NET_RPC_ERR_NULL on a NULL handle. Additive within ABI 0x0004. */
int net_rpc_request_stream_retire(RpcRequestStreamHandleC* handle);

/* Emit one response chunk via the sink (duplex handlers). Non-
 * blocking; SDK try_send semantics. Returns NET_RPC_OK on success
 * or NET_RPC_ERR_NULL on NULL handle. */
int net_rpc_response_sink_send(
    RpcResponseSinkHandleC* handle,
    const uint8_t* body_ptr,
    size_t body_len);

/* Register a client-streaming handler for `service`. Same pre-
 * registration discipline as net_rpc_serve. Returns a
 * ServeHandleC (closed via net_rpc_serve_handle_close, freed via
 * net_rpc_serve_handle_free — shared with the unary surface). */
ServeHandleC* net_rpc_serve_client_stream(
    MeshRpcHandle* handle,
    const char* service_ptr,
    size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    char** out_err);

/* Register a duplex handler. Same shape as
 * net_rpc_serve_client_stream. */
ServeHandleC* net_rpc_serve_duplex(
    MeshRpcHandle* handle,
    const char* service_ptr,
    size_t service_len,
    uint64_t handler_id,
    uint64_t handler_timeout_ms,
    char** out_err);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* NET_RPC_H */
