# C binding

Read `../apis.md` first for the four surfaces and the cross-SDK rules. This page
is only what is C-specific.

## Headers and the library — there is no single "C SDK"

C is **twelve headers over one shared library**, `libnet` — as the last column
below says on every row. Picking the wrong header is the first thing that goes
wrong; picking the wrong library is not a mistake you can make.

| Header | Guard | Surface | Link against |
|---|---|---|---|
| `net.h` | `NET_SDK_H` | Event bus | `libnet` |
| `net.go.h` | `NET_SDK_H` | Mesh, capabilities, channels, compute | `libnet` |
| `net_cortex.h` | `NET_CORTEX_H` | RedEX, CortEX, NetDb | `libnet` |
| `net_transport.h` | `NET_TRANSPORT_H` | Blob + directory transfer | `libnet` |
| `net_rpc.h` | `NET_RPC_H` | nRPC | `libnet` |
| `net_meshdb.h` | `NET_MESHDB_H` | Federated queries | `libnet` |
| `net_meshos.h` | `NET_MESHOS_H` | Daemon authoring | `libnet` |
| `net_deck.h` | `NET_DECK_H` | Operator surface | `libnet` |
| `net_org.h` | `NET_ORG_H` | Organization capability auth, unary through duplex (own ABI stamp `NET_ORG_ABI_VERSION` `0x0005`) | `libnet` |
| `net_subnet.h` | `NET_SUBNET_H` | Subnet authority — exported serve, gateway provisioning | `libnet` |
| `net_sensing.h` | `NET_SENSING_H` | Capability sensing — value provider, watch, sensed service call | `libnet` |
| `net_mcp.h` | `NET_MCP_H` | MCP bridge, consent / pin surface | `libnet` |

**`net.h` and `net.go.h` share the `NET_SDK_H` guard, and `net.go.h` is not a
superset.** Include one and the other silently vanishes. `net_ingest_raw_ex`,
`net_poll_ex` and `net_stats_ex` are `net.h`-only; every `net_mesh_*` symbol —
announce, discovery, channels, streams, the island scheduler — is in `net.go.h`.
Needing both means splitting across two translation units. The symptom is an
implicit-declaration error that reads like a missing feature flag.

```bash
cargo build --release --features ffi,net       # libnet
cargo build --release -p net-ffi               # libnet — every surface
gcc -o app app.c -L target/release -lnet -lpthread -ldl -lm
```

## Construction and lifecycle

```c
#include "net.h"

net_handle_t node = net_init("{\"num_shards\": 4}");
const char* json = "{\"sensor_id\":\"A1\",\"celsius\":22.5}";
net_ingest_raw(node, json, strlen(json));

net_poll_result_t result;
if (net_poll_ex(node, 100, NULL, &result) == 0) {
    for (size_t i = 0; i < result.count; i++) {
        printf("%.*s\n", (int)result.events[i].raw_len, result.events[i].raw);
    }
    net_free_poll_result(&result);            // MUST free
}

net_shutdown(node);
```

Configuration is a JSON string to `net_init`, which returns `NULL` on failure.

## The runtime model — synchronous polling only

No async, no callbacks, no subscribe **on the bus**. A live consumer is this
loop on an interval. Pass `NULL` as the cursor on the first call.

The mesh handle is a different story: `net_mesh_register_channel`,
`net_mesh_subscribe_channel` / `..._with_token`, and `net_mesh_publish` give C
the full distributed-channel surface, with `net_mesh_recv_shard` (or
`net_mesh_recv_shard_bytes`, whose payloads are bytes rather than base64 in
JSON) for delivery.
What C lacks is the TS/Python `node.channel()` convenience label over local
ingestion.

**The cursor trap:** `net_free_poll_result` frees `next_id` along with the
events. Copy the cursor *before* freeing, or you have a use-after-free that will
usually appear to work. `strdup(result.next_id)` and `free()` it yourself.

All functions are thread-safe, and handles can be shared across threads. Two
exceptions: `net_redis_dedup_t` is per-thread (one helper per consumer thread),
and concurrent `net_shutdown` on the same handle is serialised rather than
double-freeing.

## Ownership

| You got it from | You free it with |
|---|---|
| `net_init()` | `net_shutdown()` |
| `net_poll_ex()` | `net_free_poll_result()` |
| `net_generate_keypair()` and similar string returns | `net_free_string()` |
| A blob adapter or the blob registry: refs, fetched bytes | `net_blob_free_buffer(ptr, len)` |
| Transfer (`net_transport.h`): `net_fetch_blob` / `_discovered` bytes, `net_store_dir`'s manifest ref | `net_transport_free_buffer(ptr, len)` |
| An nRPC response / error string | `net_rpc_response_free(ptr, len)` / `net_rpc_free_cstring(s)` |
| A JSON result (`net_dir_manifest_read`, `net_blob_ref_describe`, ...) | `net_free_string(s)` |
| `net_mesh_claim_island_exclusive()` | `net_island_claim_free()`, once; `net_island_claim_release()` before it says whether the claim had been lost |

`net_version()` returns a **static** string — do not free it.
`net_free_poll_result` is idempotent and `NULL`-safe.

Never `free()` a buffer the library returned. A buffer **your** callback
returns (an nRPC or organization handler's response, a blob vtable's
`fetch` result) comes back to you: through the deallocator you register with
`net_rpc_set_callback_free` / `net_org_set_callback_free` before the
dispatcher (which is refused without it), or through the vtable's
`free_buffer`. Each buffer returns to the allocator that made it, so the
program's C runtime does not matter.

## The buffer-capacity rule no compiler enforces

`ring_buffer_capacity` must be a **power of two and at least 1024**. It is
validated in the shared core config at construction, so every binding raises the
same way — and no compile or type check catches it. The default is 65,536
events per shard, which is also why a "demonstrate backpressure" snippet that
emits a few thousand events into a default node drops nothing at all.

Spelt `net_init("{\"ring_buffer_capacity\": 1024}")` in this binding.

## Errors

Return codes: `0` = success, negative = error (`NET_ERR_*`). There is no
exception or `Result` path.

Two boundary guarantees worth knowing: panics do not unwind into your process
(the cdylib is `panic = "abort"` and every `extern "C"` body is wrapped), and
`(ptr, len)` pairs are length-validated, so a stray sign-extended `-1` returns an
error rather than undefined behaviour. `net_poll` rejects buffers under 256
bytes with `NET_ERR_BUFFER_TOO_SMALL` **without advancing the cursor** — size for
4 KB and stop thinking about it. The structured `net_poll_ex` path is unaffected.

## Protected services (org)

The org surface carries its **own ABI stamp**, `NET_ORG_ABI_VERSION`
(`0x0005`), independent of `net_rpc.h`'s, checked with
`net_org_check_abi_version(NET_ORG_ABI_VERSION)`. Pin it at init and hard-fail
on a mismatch: the check is exact-equality, so a consumer built against an older
header is refused, never waved on — rebuild against the current headers.

The four shapes are `net_org_call` (unary) plus `net_org_call_streaming` /
`net_org_call_client_stream` / `net_org_call_duplex`, with the provider verbs
`net_org_serve` / `net_org_serve_streaming` / `net_org_serve_client_stream` /
`net_org_serve_duplex`. **The streaming verbs force a second header:**
`net_org.h`'s handles are the *shared* `net_rpc.h` types (`RpcStreamHandleC`,
`ClientStreamCallHandleC`, `DuplexCallHandleC`, and the handler-side
`RpcRequestStreamHandleC` / `RpcResponseSinkHandleC`), so include both
`net_org.h` and `net_rpc.h` — and still link one `-lnet`. On the streaming verbs
a `deadline_ms` of `0` means the facade's **300 s** protected-call lifetime,
never "no deadline"; unary `net_org_call` stays unbounded at `0`. Full contract:
`org.md`.

## Gaps

`bindings/coverage.md` is authoritative. The one to know: **no A2A** (free or
paid, serving or calling), in any
header. Payments likewise — there is no `net_payment_*` or `net_x402_*` symbol
and no payments cdylib.

## Where to look when this page is not enough

- **Authoritative source:** `net/crates/net/include/` — the headers are the
  contract, and `README.md` there carries the guard and library table above.
- **Checked examples:** `../examples/hello.c` and `../examples/observe.c` — the
  second uses `net_stats_ex` and notes why it cannot also include `net.go.h`.
  Syntax-checked against the public headers in CI. Not linked, not run.

## Never infer from another binding

- The event bus has **no async anything**: no subscribe, no iterator. The
  callbacks C does have (nRPC and organization handlers, blob adapter
  vtables) follow the ownership rule above.
- Memory is yours to free, on the rules above. Every other binding manages
  it for you.
- A symbol existing in one header does not make it reachable from your
  translation unit — see the guard collision above.
