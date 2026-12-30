/*
 * net_org.h — C SDK header for the organization capability-auth C ABI.
 *
 * One of twelve headers, all resolving against a single shared library.
 * Mirrors the layout of `net_rpc.h` next to it. The Go binding's
 * `go/org.go` cgo include block is the de-facto contract for non-Go
 * consumers; this file is the canonical drop-in for C / C++ / Zig /
 * Swift / Java JNI.
 *
 * These symbols are compiled into `libnet`. `bindings/go/org-ffi` is an
 * rlib linked into it and emits no library of its own — there is no
 * `libnet_org` to build or link.
 *
 * This is the organization verb facade — the same verbs (call: unary and the
 * three streaming shapes; serve), five concepts, and four error domains the
 * Rust, Node, and Python SDKs expose. It wraps `net_sdk::org`; every authority
 * decision already happened in Rust. C code here is marshaling.
 *
 * # Build
 *
 *   cargo build --release -p net-ffi
 *
 *   Linux:   target/release/libnet.so
 *   macOS:   target/release/libnet.dylib
 *   Windows: target/release/net.dll  (+ net.dll.lib import library)
 *
 * This surface wraps `Arc<MeshNode>` handles minted elsewhere in the same
 * library (via `net_mesh_arc_clone`). Both live in `libnet`, so there is
 * one `-l`:
 *
 *   gcc -o app app.c -L target/release -lnet -lpthread -ldl -lm
 *
 * Do not add a second `-l`. One cdylib per surface is what the
 * consolidation removed: each embedded its own copy of the core, so
 * linking two put two copies of the core's statics in one process —
 * including the registry `parking_lot` uses to track blocked threads,
 * which made a lock releasable without waking its waiter.
 *
 * # ABI versioning
 *
 * Call `net_org_check_abi_version(NET_ORG_ABI_VERSION)` at process
 * init and refuse to load on a negative return. The org surface
 * carries its OWN ABI stamp, versioned independently of net_rpc's,
 * starting at `0x0001`.
 *
 * # Handle model
 *
 * Every Rust object that crosses the FFI is a heap-allocated `Box`
 * handed back as `*mut T`. The caller owns the pointer and MUST call
 * the matching `_free` exactly once. The frees take a DOUBLE pointer
 * (`T**`) and NULL the caller's slot, so a language finalizer racing
 * an explicit close cannot double-free.
 *
 * # The secret asymmetry (the one rule that shapes this header)
 *
 * Public signed credentials (membership, dispatcher grant, capability
 * grants) cross as wire BYTES — they are designed to transit. The
 * audience secret — the raw 32-byte discovery key — crosses ONLY as
 * a file PATH. There is deliberately no bytes variant, in any
 * function, ever: a discovery key must never enter a garbage-collected
 * runtime's heap. Rust loads each secret through a checked loader
 * (validates the opened object, zeroizes on drop) and never returns
 * one.
 *
 * # Error model
 *
 * `int` return codes — `NET_ORG_OK` (0) on success, negative on
 * failure. The four CALL domains map to distinct codes
 * (CREDENTIALS / DISCOVERY / ADMISSION_DENIED / RPC) so a caller can
 * branch without parsing; the full `org:<domain>:<kind>` wire string
 * is written to the `out_err` out-param. Caller frees the message via
 * `net_org_free_cstring`.
 *
 *   org:credentials:<kind>       LOCAL — nothing was sent
 *   org:discovery:<kind>         LOCAL — nothing was sent
 *   org:admission_denied:<coarse> REMOTE — the provider's engine refused
 *                                 (denied / not_supported / unavailable —
 *                                  a precise reason would be a credential
 *                                  oracle, so the bucket is deliberately coarse)
 *   org:rpc:<nrpc-kind>: <detail> transport / non-admission server error
 *
 * A binding that cannot classify a wire string reports `unknown`
 * (NET_ORG_ERR_UNCLASSIFIED) — never one of the four canonical
 * domains it could not establish, and never a success.
 *
 * Provisioning failures (NET_ORG_ERR_PROVISION) are their own class:
 * a node either starts correctly or it does not, so they are NOT a
 * call-domain result and carry a plain message, not the org: wire.
 *
 * # Disposal, and its security consequence
 *
 * Close every client. While an OrgClient is un-closed its
 * consumer-audience lease stays installed, so the node keeps ingest
 * authority for those grants — it can still open and store inbound
 * private announcements for a credential set the application has
 * logically finished with. Closing is not hygiene; it is the
 * withdrawal step.
 */

#ifndef NET_ORG_H
#define NET_ORG_H

#include <stdint.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ======================================================================
 * ABI version.
 * ==================================================================== */

/* The ABI this header describes. Independent of NET_RPC_ABI_VERSION.
 *
 *   0x0001 — the unary surface (credentials / bind / call / call_exported /
 *            serve + provisioning + the net_subnet.h authority entry points).
 *   0x0002 — ORG_SCOPED_STREAMING_PLAN Stage 4 (§4.4): the streaming call
 *            verbs (net_org_call_streaming / _client_stream / _duplex — the
 *            SHARED net_rpc.h handle types), the shape handler dispatchers
 *            (net_org_set_{streaming,client_streaming,duplex}_handler_
 *            dispatcher), and net_org_serve_{streaming,client_stream,duplex}.
 *            ADDITIVE — every 0x0001 symbol keeps its signature.
 *   0x0003 — net_org_prepare. ADDITIVE.
 *   0x0004 — net_org_set_session_membership and net_org_present_membership.
 *            ADDITIVE.
 *   0x0005 — net_org_join_open_mesh, net_org_open_mesh_status,
 *            net_org_open_mesh_free, net_org_ensure_session and
 *            net_org_prove_identity. ADDITIVE.
 */
#define NET_ORG_ABI_VERSION 0x0005

/* Returns the ABI version the loaded library was built with. */
uint32_t net_org_abi_version(void);

/* Returns NET_ORG_OK iff the loaded library's ABI is EXACTLY `expected` —
 * equality, not ">=". Returns NET_ORG_ERR_NULL on ANY mismatch (older or
 * newer): a stale header against a newer library is precisely what this
 * check exists to catch. "A newer library satisfies an older header" only
 * holds when every bump is additive, which nothing enforces. Pin
 * NET_ORG_ABI_VERSION at init, hard-fail on a negative return, and rebuild
 * against the current headers. */
int net_org_check_abi_version(uint32_t expected);

/* ======================================================================
 * Error codes.
 *
 * The org surface uses its own small negative namespace starting at -1
 * (the per-surface house convention that net_rpc.h / net_deck.h /
 * net_meshos.h follow — it predates the one-library consolidation and
 * outlived it), NOT the base surface's shared net_error_t enum. Kept in
 * sync with the Rust `pub const NET_ORG_*` in
 * bindings/go/org-ffi/src/lib.rs.
 * ==================================================================== */

#define NET_ORG_OK                     0
#define NET_ORG_ERR_NULL              -1   /* null/invalid pointer or buffer */
#define NET_ORG_ERR_INVALID_UTF8      -2   /* a (ptr,len) string was non-UTF-8 */
#define NET_ORG_ERR_CREDENTIALS       -3   /* CALL domain: local credential refusal */
#define NET_ORG_ERR_DISCOVERY         -4   /* CALL domain: no authorized provider */
#define NET_ORG_ERR_ADMISSION_DENIED  -5   /* CALL domain: provider engine refused */
#define NET_ORG_ERR_RPC               -6   /* CALL domain: transport / server error */
#define NET_ORG_ERR_CLOSED            -7   /* client handle is closed (binding sentinel) */
#define NET_ORG_ERR_UNCLASSIFIED      -8   /* parser/ABI fallback (§D5a) */
#define NET_ORG_ERR_NO_DISPATCHER     -9   /* serve before set_handler_dispatcher */
#define NET_ORG_ERR_ALREADY_SERVING  -10   /* serve: service already served on this node */
#define NET_ORG_ERR_SERVE            -11   /* serve: other failure (bad name, no authority) */
#define NET_ORG_ERR_PROVISION        -12   /* provisioning (§D9) failed — NOT a call domain */
#define NET_ORG_ERR_SUBNET           -13   /* subnet provision/config/serve (net_subnet.h) — carries subnet:<kind> */

/* ======================================================================
 * Access modes (who may call, and how the service is announced).
 * ==================================================================== */

#define NET_ORG_ACCESS_SAME_ORG 0  /* this node's own organization */
#define NET_ORG_ACCESS_GRANTED  1  /* another org holding a capability grant */

/* ======================================================================
 * Opaque handle types.
 * ==================================================================== */

typedef struct NetOrgCredentials NetOrgCredentials;
typedef struct NetOrgClient      NetOrgClient;
typedef struct NetOrgServeHandle NetOrgServeHandle;

/* The SHARED streaming handle types (ABI 0x0002) — the exact types net_rpc.h
 * declares and its net_rpc_stream_* / net_rpc_client_stream_* /
 * net_rpc_duplex_* entry points take. net_org_call_streaming /
 * _client_stream / _duplex hand these out; drive and free them with net_rpc.h
 * (one libnet, one handle vocabulary). Declared here the same way
 * net_compute_mesh_arc_t is — forward-typedefed so this header is
 * self-contained; a translation unit including both headers sees the same
 * typedef twice, which is the established shape (C11-compatible) of these
 * sibling headers. */
typedef struct RpcStreamHandleC        RpcStreamHandleC;
typedef struct ClientStreamCallHandleC ClientStreamCallHandleC;
typedef struct DuplexCallHandleC       DuplexCallHandleC;
/* The per-call handles the shape handler dispatchers borrow across one
 * callback (net_org_set_*_handler_dispatcher below): drain the request
 * stream with net_rpc_request_stream_next, emit through
 * net_rpc_response_sink_send. Same sharing rule as above. */
typedef struct RpcRequestStreamHandleC RpcRequestStreamHandleC;
typedef struct RpcResponseSinkHandleC  RpcResponseSinkHandleC;

/* The Arc<MeshNode> handle minted by the base libnet. Declared there
 * (`net.go.h`) as `net_compute_mesh_arc_t` over the tag
 * `net_compute_mesh_arc_s`; forward-declared here with the SAME tag so this
 * header is self-contained AND a translation unit including both headers
 * sees one compatible typedef (the same C11-compatible shape the shared
 * streaming handles below use). The same underlying pointer. */
typedef struct net_compute_mesh_arc_s net_compute_mesh_arc_t;

/* ======================================================================
 * net_org_caller_t — the provider-verified facts about an admitted call.
 *
 * Five 32-byte ids, an exact projection of the Rust `OrgCaller`. Every
 * field was verified by the admission engine before the handler ran;
 * none is caller-claimed. Layout is part of the ABI (guarded by a Rust
 * offset test) — 160 bytes, no padding.
 * ==================================================================== */

typedef struct {
    uint8_t caller[32];        /* the acting entity S */
    uint8_t acting_org[32];    /* the organization S acted for */
    uint8_t provider_org[32];  /* this provider's owner organization */
    uint8_t provider[32];      /* this exact provider node */
    uint8_t capability[32];    /* the capability that was invoked */
} net_org_caller_t;

/* ======================================================================
 * Out-of-band buffer frees.
 * ==================================================================== */

/* Free a CString returned via an `out_err` out-param. Idempotent on NULL. */
void net_org_free_cstring(char* s);

/* Free a response body returned via `out_resp_ptr` (from net_org_call).
 * Pass the SAME `len` you received. Idempotent on NULL or zero length. */
void net_org_response_free(uint8_t* ptr, size_t len);

/* ======================================================================
 * OrgCredentials — public bytes + audience-secret PATHS.
 * ==================================================================== */

/* Build a validated credential set. Public credentials cross as bytes;
 * audience secrets cross ONLY as file paths (there is no bytes variant).
 *
 * `grant_ptrs` / `grant_lens` are parallel arrays of length `grant_count`
 * (may be 0). `audience_secret_paths` is an array of NUL-terminated path
 * strings of length `audience_secret_count` (may be 0).
 *
 * On success `*out_creds` receives an owned handle. On failure returns a
 * negative code (typically NET_ORG_ERR_CREDENTIALS) and writes the
 * `org:credentials:<kind>` wire to `*out_err`. Signature verification and
 * binding checks run in Rust; the caller never sees a key. */
int net_org_credentials_new(
    const uint8_t* membership_ptr, size_t membership_len,
    const uint8_t* dispatcher_ptr, size_t dispatcher_len,
    const uint8_t* const* grant_ptrs, const size_t* grant_lens, size_t grant_count,
    const char* const* audience_secret_paths, size_t audience_secret_count,
    NetOrgCredentials** out_creds, char** out_err);

/* Free an unconsumed credential handle and NULL `*credentials`.
 * Idempotent on NULL or a pointer to NULL. A handle consumed by
 * net_org_bind is already NULL, so this is then a no-op. */
void net_org_credentials_free(NetOrgCredentials** credentials);

/* ======================================================================
 * OrgClient — bind, call, cancel, close.
 * ==================================================================== */

/* Bind a credential set to a mesh node, producing a client.
 *
 * `mesh_arc` MUST come from net_mesh_arc_clone; it is CONSUMED here (the
 * same ownership transfer net_rpc_new makes) — mint a fresh clone per bind
 * and do NOT free it. The node itself lives on via the Go MeshNode's own
 * Arc; a failed bind simply drops this clone.
 *
 * `credentials` is CONSUMED unconditionally — the bind takes the set by
 * value, so `*credentials` is set to NULL on BOTH success and failure. A
 * failed bind means the credentials do not match this node's identity or
 * authority; retrying with the same set would not succeed.
 *
 * On success `*out_client` receives an owned handle. On failure returns
 * NET_ORG_ERR_CREDENTIALS and writes the `org:credentials:<kind>` wire to
 * `*out_err`. Requires an installed node authority (see
 * net_org_install_authority). */
int net_org_bind(net_compute_mesh_arc_t* mesh_arc,
                 NetOrgCredentials** credentials,
                 NetOrgClient** out_client, char** out_err);

/* Close the client: releases the consumer-audience lease, frees the
 * handle, and NULLs `*client`. Idempotent on NULL or a pointer to NULL.
 * Every non-NULL handle must be freed exactly once — the double pointer
 * makes a finalizer/close double-free unrepresentable. */
void net_org_client_free(NetOrgClient** client);

/* Call a protected service. Bytes in, bytes out — the caller marshals.
 *
 * `deadline_ms == 0` means the facade's default; a positive value is a
 * hard deadline. `cancel_token == 0` means uncancellable; a non-zero
 * token (from net_org_reserve_cancel_token) lets a concurrent
 * net_org_cancel_call drop the one in-flight future. Deadline and cancel
 * are execution control — they select no provider, no grant, and no
 * authority.
 *
 * On success writes `(*out_resp_ptr, *out_resp_len)` (free with
 * net_org_response_free) and returns NET_ORG_OK. On failure returns the
 * domain code and writes the `org:<domain>:<kind>` wire to `*out_err`.
 * A signed proof is never resent: the facade never retries. */
int net_org_call(NetOrgClient* client,
                 const char* service_ptr, size_t service_len,
                 const uint8_t* req_ptr, size_t req_len,
                 uint64_t deadline_ms, uint64_t cancel_token,
                 uint8_t** out_resp_ptr, size_t* out_resp_len, char** out_err);

/* Get ready to call a service at every provider net_org_call could pick
 * now, so that the first call to each does not wait an extra round trip.
 *
 * Writes how many are ready to `*out_ready` (may be NULL) and returns
 * NET_ORG_OK. Calls work without this. Providers come and go, so repeat it
 * now and then: one that is ready already is sent nothing. On failure
 * returns the domain code and writes the `org:<domain>:<kind>` wire to
 * `*out_err`. */
int net_org_prepare(NetOrgClient* client,
                    const char* service_ptr, size_t service_len,
                    size_t* out_ready, char** out_err);

/* Call a subnet-EXPORTED service (SSDK §3.6). Identical contract to
 * net_org_call — bytes in, bytes out, one send, never a retry — but
 * discovery runs on the PUBLIC plane through the verified ownership
 * projection. The caller presents organization authority only; it names
 * no subnet, joins no subnet, and receives no subnet context. On the org
 * client handle deliberately: this is an organization call to a publicly
 * discoverable service. (Serve/provision live in net_subnet.h.) */
int net_org_call_exported(NetOrgClient* client,
                          const char* service_ptr, size_t service_len,
                          const uint8_t* req_ptr, size_t req_len,
                          uint64_t deadline_ms, uint64_t cancel_token,
                          uint8_t** out_resp_ptr, size_t* out_resp_len, char** out_err);

/* Reserve a cancel token scoped to this client's node, for a subsequent
 * cancellable net_org_call. Reserve BEFORE the call so a cancel that
 * races registration is still delivered. Returns 0 if `client` is NULL. */
uint64_t net_org_reserve_cancel_token(NetOrgClient* client);

/* Drop the ONE in-flight call bound to `cancel_token`. Idempotent; a
 * no-op on token 0, a NULL client, or a token no call reserved. It never
 * launches a second attempt (the no-retry rule). */
int net_org_cancel_call(NetOrgClient* client, uint64_t cancel_token);

/* ======================================================================
 * Streaming calls (ABI 0x0002, §4.4) — the three protected shapes.
 *
 * All three return the SHARED net_rpc.h handle types: drive them with
 * net_rpc_stream_next / net_rpc_client_stream_send / net_rpc_duplex_* and
 * free them with the matching net_rpc_*_free. There is deliberately no
 * second stream wrapper on this surface (one libnet, one handle
 * vocabulary), so code that drains a public stream drains an org stream
 * unchanged.
 *
 * `deadline_ms == 0` is the facade's default 300 s protected-call lifetime
 * (Owner Q1) and NEVER "no deadline" — a protected call's lifetime is
 * finite by contract. `cancel_token == 0` means uncancellable; a non-zero
 * token (from net_org_reserve_cancel_token) lets net_org_cancel_call drop
 * the in-flight construction or a parked chunk wait. Neither argument is an
 * authorization input.
 *
 * Opening failures return the domain code and write the
 * `org:<domain>:<kind>` wire to `*out_err` (exactly like net_org_call).
 * MIDSTREAM failures arrive through the handle operations' `out_err` in the
 * SAME `org:` vocabulary — an org stream never speaks the bare nRPC
 * `<kind>:` shape — so one parser (the `org:` wire) classifies both.
 *
 * On success `*out_stream` / `*out_handle` receives an owned handle. */

/* One request in (the signed opening binds it), raw chunks out. */
int net_org_call_streaming(NetOrgClient* client,
                           const char* service_ptr, size_t service_len,
                           const uint8_t* req_ptr, size_t req_len,
                           uint64_t deadline_ms, uint64_t cancel_token,
                           RpcStreamHandleC** out_stream, char** out_err);

/* A stream of requests in, one terminal response out. The wire opening
 * rides the first net_rpc_client_stream_send (the signed opening binds the
 * finalized first chunk) or _finish for the zero-item path. */
int net_org_call_client_stream(NetOrgClient* client,
                               const char* service_ptr, size_t service_len,
                               uint64_t deadline_ms, uint64_t cancel_token,
                               ClientStreamCallHandleC** out_handle,
                               char** out_err);

/* Bidirectional: request chunks in, response chunks out (auto-split at
 * construction, like the public handle). */
int net_org_call_duplex(NetOrgClient* client,
                        const char* service_ptr, size_t service_len,
                        uint64_t deadline_ms, uint64_t cancel_token,
                        DuplexCallHandleC** out_handle, char** out_err);

/* ======================================================================
 * serve — register a protected handler.
 * ==================================================================== */

/* The process-wide handler dispatcher Rust calls when an admitted request
 * lands. It receives the reserved `handler_id`, the verified caller, and
 * the request bytes; on success it returns a response it allocated with
 * its own allocator via `(*out_resp_ptr, *out_resp_len)` and returns
 * NET_ORG_OK; on failure it writes `*out_err` and returns non-zero. Rust
 * copies the response, then releases it (and any `*out_err` string)
 * through the deallocator registered with net_org_set_callback_free. To signal a
 * typed application status, write an "nrpc:app_error:0x<code>:<body>"
 * message to `*out_err`. `<code>` MUST be in the application band
 * 0x8000-0xFFFF; any lower code surfaces to the caller as Internal. */
typedef int (*NetOrgHandlerFn)(
    uint64_t handler_id, const net_org_caller_t* caller,
    const uint8_t* req_ptr, size_t req_len,
    uint8_t** out_resp_ptr, size_t* out_resp_len, char** out_err);

/* Register the deallocator for buffers the handler callbacks allocate.
 * MUST be called before any dispatcher registration.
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
typedef void (*NetOrgCallbackFreeFn)(void* ptr);

int net_org_set_callback_free(NetOrgCallbackFreeFn free_fn);

/* Register the process-wide dispatcher. First call wins; later calls are
 * no-ops. Call once at init before net_org_serve.
 *
 * Returns 0 on success, or NET_ORG_ERR_NULL on every platform if
 * net_org_set_callback_free has not been called: without it this library
 * has no way to release a handler's buffers (and on Windows freeing them
 * itself would corrupt another module's CRT heap), so it refuses here
 * rather than leak or corrupt at the first call. */
int net_org_set_handler_dispatcher(NetOrgHandlerFn dispatcher);

/* ======================================================================
 * Streaming handler dispatch + serve (ABI 0x0002, §4.4).
 *
 * The fn types are net_rpc.h's handler fn types plus a leading
 * `const net_org_caller_t*` — the provider-verified admission facts ride
 * the same per-call handles (RpcRequestStreamHandleC /
 * RpcResponseSinkHandleC) the nRPC shape dispatchers hand out. Each
 * dispatcher is process-wide, first-call-wins, and refuses registration
 * until net_org_set_callback_free has been called (same rule as
 * net_org_set_handler_dispatcher — callback-buffer ownership).
 *
 * # Handler-drop contract (spec §2.2; the F-S3.1-2 level, stated for this
 * surface)
 *
 * The retire supervisor may drop the handler future WITHOUT a final poll.
 * At this callback boundary: a handler still executing when a deadline,
 * cancel, revocation, or service teardown retires the call is NOT
 * interrupted at a library-visible point and will NOT receive a
 * cancellation callback or any final-polled notification. Cancellation is
 * observed ONLY through the retirement observables —
 * net_rpc_request_stream_next returning NET_RPC_ERR_STREAM_DONE and
 * net_rpc_response_sink_send returning NET_RPC_ERR_STREAM_DONE — and a
 * handler MUST exit cooperatively when they fire. Never block past them
 * waiting for an event the retired fold can no longer produce; never
 * assume a final poll will run cleanup.
 * ==================================================================== */

/* Server-streaming: one request in, chunks out via the sink. The terminal
 * frame is the substrate fold's, emitted after the handler returns. To
 * signal a typed application status, write an
 * "nrpc:app_error:0x<code>:<body>" message to `*out_err`. `<code>` MUST be
 * in the application band 0x8000-0xFFFF; any lower code surfaces to the
 * caller as Internal (the same clamp on every shape). */
typedef int (*NetOrgStreamingHandlerFn)(
    uint64_t handler_id, const net_org_caller_t* caller,
    const uint8_t* req_ptr, size_t req_len,
    RpcResponseSinkHandleC* response_sink, char** out_err);

/* Client-streaming: drain the request stream, return one terminal response
 * the callback allocated with malloc (released through the registered
 * deallocator). */
typedef int (*NetOrgClientStreamingHandlerFn)(
    uint64_t handler_id, const net_org_caller_t* caller,
    RpcRequestStreamHandleC* request_stream,
    uint8_t** out_resp_ptr, size_t* out_resp_len, char** out_err);

/* Duplex: drain the request stream AND emit through the sink. No terminal
 * response body — the response stream's terminal frame terminates the
 * call. */
typedef int (*NetOrgDuplexHandlerFn)(
    uint64_t handler_id, const net_org_caller_t* caller,
    RpcRequestStreamHandleC* request_stream,
    RpcResponseSinkHandleC* response_sink, char** out_err);

/* Register the process-wide shape dispatchers. First call wins. Each
 * refuses (NET_ORG_ERR_NULL + a loud diagnostic) until
 * net_org_set_callback_free has been called. */
int net_org_set_streaming_handler_dispatcher(NetOrgStreamingHandlerFn dispatcher);
int net_org_set_client_streaming_handler_dispatcher(
    NetOrgClientStreamingHandlerFn dispatcher);
int net_org_set_duplex_handler_dispatcher(NetOrgDuplexHandlerFn dispatcher);

/* Reserve a fresh handler id. Reserve the id, store the callable under it
 * in the language-side registry, THEN call net_org_serve — pre-registration
 * closes the request-arrives-before-store race. */
uint64_t net_org_reserve_handler_id(void);

/* Register a protected service. `mesh_arc` is CONSUMED (mint a fresh clone
 * per call; do NOT free it — the node lives on via the Go MeshNode).
 * `access` is NET_ORG_ACCESS_SAME_ORG / _GRANTED.
 * `handler_id` MUST already be reserved AND stored in the language registry.
 *
 * On success `*out_handle` receives an owned handle. On failure returns a
 * negative code (NET_ORG_ERR_ALREADY_SERVING / _NO_DISPATCHER / _SERVE) and
 * writes a message to `*out_err`. Requires an installed node authority. */
int net_org_serve(net_compute_mesh_arc_t* mesh_arc,
                  const char* service_ptr, size_t service_len,
                  int access, uint64_t handler_id,
                  NetOrgServeHandle** out_handle, char** out_err);

/* Register a protected streaming service per shape (ABI 0x0002, §4.4).
 * Identical contract to net_org_serve — `mesh_arc` CONSUMED, `access` is
 * NET_ORG_ACCESS_SAME_ORG / _GRANTED, `handler_id` already reserved AND
 * stored, the returned handle freed with net_org_serve_handle_free — with
 * each shape's dispatcher required first (NET_ORG_ERR_NO_DISPATCHER
 * otherwise). The handler-drop contract above binds these handlers. */
int net_org_serve_streaming(net_compute_mesh_arc_t* mesh_arc,
                            const char* service_ptr, size_t service_len,
                            int access, uint64_t handler_id,
                            NetOrgServeHandle** out_handle, char** out_err);
int net_org_serve_client_stream(net_compute_mesh_arc_t* mesh_arc,
                                const char* service_ptr, size_t service_len,
                                int access, uint64_t handler_id,
                                NetOrgServeHandle** out_handle, char** out_err);
int net_org_serve_duplex(net_compute_mesh_arc_t* mesh_arc,
                         const char* service_ptr, size_t service_len,
                         int access, uint64_t handler_id,
                         NetOrgServeHandle** out_handle, char** out_err);

/* Diagnostic: the handler_id of this ServeHandle. 0 on NULL. */
uint64_t net_org_serve_handle_id(const NetOrgServeHandle* handle);

/* Unregister the service. Idempotent; in-flight handlers continue but no
 * new requests are dispatched. No-op on NULL. */
void net_org_serve_handle_close(NetOrgServeHandle* handle);

/* Free the ServeHandle (implicitly closing) and NULL `*handle`. Idempotent
 * on NULL or a pointer to NULL. */
void net_org_serve_handle_free(NetOrgServeHandle** handle);

/* ======================================================================
 * Provisioning (§D9) — node startup, distinct from adoption / issuance.
 * ==================================================================== */

/* Install an adopted node authority from the directory `net node adopt`
 * wrote. Required before net_org_bind can succeed or a granted service can
 * serve. `mesh_arc` is CONSUMED (mint a fresh clone per call; do NOT free
 * it — the install mutates the node's shared state, visible via the Go
 * MeshNode afterward). On failure returns NET_ORG_ERR_PROVISION with a
 * plain message on `*out_err` (NOT a call-domain result). */
int net_org_install_authority(net_compute_mesh_arc_t* mesh_arc,
                              const char* dir_ptr, size_t dir_len,
                              char** out_err);

/* Say whose sessions a node that belongs to an organization accepts: its
 * own organization's current members (the default), those of the partners,
 * or, with `anyone` non-zero, everyone with the mesh key. `partners` is
 * `partners_len` bytes, 32 for each organization's id; NULL with 0 means
 * none. The partner's nodes have to list this one's organization as well.
 * It applies to new sessions. `mesh_arc` is CONSUMED (mint a fresh clone
 * per call; do NOT free it). */
int net_org_set_session_membership(net_compute_mesh_arc_t* mesh_arc,
                                   const uint8_t* partners,
                                   size_t partners_len, int anyone,
                                   char** out_err);

/* Show a membership certificate when connecting, on a node that no
 * organization has adopted, such as a client. A node that belongs to an
 * organization accepts its members only. `cert` is the certificate's wire
 * bytes, and it has to name this node's identity; otherwise
 * NET_ORG_ERR_PROVISION with a plain message on `*out_err`. `mesh_arc` is
 * CONSUMED (mint a fresh clone per call; do NOT free it). */
int net_org_present_membership(net_compute_mesh_arc_t* mesh_arc,
                               const uint8_t* cert, size_t cert_len,
                               char** out_err);

/* Make sure there is a session with `node_id` before talking to it: a node
 * learned of through a hub is reachable even though none was ever opened. Tries
 * it directly, then through the hub, within `timeout_ms`. Returns 1 for a
 * session that was there, 2 for a direct one, 3 for one through the hub, or
 * NET_ORG_ERR_PROVISION with a plain message on `*out_err`. The node has to
 * have announced its Noise key, as every node on an open mesh does. `mesh_arc`
 * is CONSUMED (mint a fresh clone per call; do NOT free it). */
int net_org_ensure_session(net_compute_mesh_arc_t* mesh_arc, uint64_t node_id,
                           uint64_t timeout_ms, char** out_err);

/* Prove to `peer_node_id`, on the current session, that this node holds its
 * identity's key. A provider that lets in only the callers it lists needs it
 * before a direct call; a new session needs it again. Otherwise
 * NET_ORG_ERR_PROVISION with a plain message on `*out_err`. `mesh_arc` is
 * CONSUMED (mint a fresh clone per call; do NOT free it). */
int net_org_prove_identity(net_compute_mesh_arc_t* mesh_arc,
                           uint64_t peer_node_id, char** out_err);

/* Keeps a node on its open mesh. */
typedef struct net_org_open_mesh_s net_org_open_mesh_t;

/* Put this program on an open mesh: find or make its identity there, start its
 * node and attach it to a hub. The mesh key is public, so anyone may be on the
 * other end: whatever the node serves, strangers can call.
 *
 * `mesh` is the name of a mesh joined on this machine (by the CLI too), or
 * "<descriptor file or text>#<root key>". `app` names the program there, in
 * 1-64 characters of [A-Za-z0-9._-]; the identity is kept under that name. The
 * rest may be NULL or 0: `profile` ("default"), `state_dir` (beside the CLI's
 * state), `bind_addr` (any free port) and `wait_ms`, how long the hubs have to
 * answer (20 seconds).
 *
 * On success `*out_node` is a started node of net.h (net_meshnode_t), and
 * `*out_open_mesh` is what keeps it on the mesh. Call net_mesh_shutdown, then
 * net_org_open_mesh_free, then net_mesh_free. Otherwise NET_ORG_ERR_PROVISION
 * with a plain message on `*out_err`. */
int net_org_join_open_mesh(const char* mesh, const char* app,
                           const char* profile, const char* state_dir,
                           const char* bind_addr, uint64_t wait_ms,
                           struct net_meshnode_s** out_node,
                           net_org_open_mesh_t** out_open_mesh,
                           char** out_err);

/* How the node stands on its open mesh: 1 while it is attached to a hub, whose
 * node id goes to `*out_hub`; 0 while it is not, with the reason on `*out_err`
 * when there is one; or a negative NET_ORG_ERR_*. The name of the mesh goes to
 * `*out_name`. Free both strings with net_org_free_cstring. Each output may be
 * NULL. */
int net_org_open_mesh_status(const net_org_open_mesh_t* open_mesh,
                             char** out_name, uint64_t* out_hub,
                             char** out_err);

/* Stop keeping the node on its open mesh, and let another process use its
 * identity. NULLs `*open_mesh`. Idempotent. */
void net_org_open_mesh_free(net_org_open_mesh_t** open_mesh);

/* Install a PROVIDER grant audience so a granted service can seal
 * envelopes. The grant crosses as wire bytes; its secret crosses as a
 * PATH, never bytes. `mesh_arc` is CONSUMED (mint a fresh clone per call;
 * do NOT free it). A SameOrg provider does not need this; only a Granted
 * provider does. On failure returns NET_ORG_ERR_PROVISION with a plain
 * message. */
int net_org_install_provider_grant_audience(
    net_compute_mesh_arc_t* mesh_arc,
    const uint8_t* grant_ptr, size_t grant_len,
    const char* secret_path_ptr, size_t secret_path_len,
    char** out_err);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* NET_ORG_H */
