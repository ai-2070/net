---
title: Discover and Invoke
description: "The core agent loop, without an MCP host in the middle: ask the mesh who can do the work, then make a typed call and get a typed result."
---

# Discover and Invoke

This guide uses Net's native SDK path: query the mesh for providers, choose one,
then make a typed call. Native capabilities can also define streams, task state,
and artifact movement. For existing MCP tools that only need request/response, use
the [MCP bridge](/docs/guides/wrap-mcp-server).

## Discover: query by capability, not by host

A node **announces** what it can do (tags, schema, availability); every peer folds
that announcement into a local capability index; you query the index by what you
need. From the CLI:

```
net-mesh cap query --tag hardware.gpu --tag hardware.gpu.vram_gb=24
net-mesh cap nodes    # every (node, capabilities) the index knows
net-mesh cap show     # the local node's own capabilities
```

`--tag` is required and repeatable; a node matches only when its advertised set
contains **every** tag you list. Announcements propagate multi-hop across the mesh
(bounded by a hop count), so `net-mesh cap query` can return a node several hops
away, not just a direct neighbor.

Two things to get right, because the CLI will not warn you:

- **Tags are matched as exact strings, against the canonical wire form.** The
  index holds what the node announced — `hardware.gpu`, `hardware.gpu.vram_gb=24`
  — so `--tag gpu` or `--tag vram:24` match nothing at all. A typed builder
  (`HardwareCapabilities::new().with_gpu(...)`) emits the canonical form; see
  [Capabilities](/docs/concepts/capabilities) for the full key schema.
- **The CLI is separator-sensitive; the SDK is not.** `cap query` does plain set
  membership, so a node that announced `hardware.gpu.vram_gb=24` is not found by
  `--tag hardware.gpu.vram_gb:24`. The SDK's `has_tag` deliberately treats `=`
  and `:` as equivalent — the CLI path does not go through it. Match the
  separator the announcer used, or query from the SDK.
- **There is no threshold matching here.** `--tag hardware.gpu.vram_gb=24` means
  _exactly 24_, not _at least 24_ — a 80 GB H100 does not match. For "≥ 24 GB"
  you need a predicate (`num_at_least`) through the SDK, below.

From the SDK, the same query returns node ids you can call directly:

```rust
use net_sdk::capabilities::CapabilityFilter;

let filter = CapabilityFilter {
    require_gpu: true, min_vram_gb: Some(24), ..Default::default()
};
// Sync: the node ids that match right now.
let nodes: Vec<u64> = mesh.find_nodes(&filter);
```

```typescript
// Sync: the node ids that match right now, as bigint[].
const nodes: bigint[] = node.findNodes({ requireGpu: true, minVramGb: 24 });
```

```python
# Sync: the node ids that match right now.
nodes = node.find_nodes({"require_gpu": True, "min_vram_gb": 24})
```

```go
// The node ids that match right now. The error is the cgo boundary, not the query.
nodes, err := node.FindNodes(net.CapabilityFilter{RequireGPU: true, MinVRAMGB: 24})
```

The filter is a typed struct in Rust and Go, an object literal in TypeScript, and a
plain dict in Python. The fields are the same and the thresholds are in gigabytes.

For richer predicates (numeric thresholds, semver, AND/OR/NOT), see the capability
predicate surface in [Capabilities](/docs/concepts/capabilities).

## Invoke: a capability is an nRPC service

Discovery is advisory — it tells you _who can_. To actually do the work, call the
capability. A native capability is served over **nRPC** (typed request/response on
the mesh):

```rust
use net_sdk::mesh::MeshBuilder;
use net_sdk::mesh_rpc::{CallOptions, CallOptionsTyped, Codec};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

#[derive(Serialize, Deserialize)]
struct SummarizeReq { text: String }
#[derive(Serialize, Deserialize)]
struct SummarizeResp { summary: String }

// Provider side: announce + serve a capability.
let provider = MeshBuilder::new("127.0.0.1:0", &psk)?.build().await?;
let _handle = provider.serve_rpc_typed("summarize", Codec::Json,
                                       |req: SummarizeReq| async move {
    Ok::<_, String>(SummarizeResp { summary: summarize(&req.text) })
})?;

// Caller side: discover a provider, then make a typed call with a deadline.
let caller = MeshBuilder::new("127.0.0.1:0", &psk)?.build().await?;
// (handshake / join the mesh — see the harness note below)
let resp: SummarizeResp = caller.call_typed(
    provider_node_id,
    "summarize",
    &SummarizeReq { text: "…".into() },
    CallOptionsTyped {
        raw: CallOptions {
            deadline: Some(Instant::now() + Duration::from_millis(500)),
            ..Default::default()
        },
        ..Default::default()
    },
).await?;
```

```typescript
import { MeshNode } from '@net-mesh/sdk';

interface SummarizeReq { text: string }
interface SummarizeResp { summary: string }

// Provider side: serve a capability.
const provider = await MeshNode.create({ bindAddr: '127.0.0.1:0', psk });
const handle = provider.rpc().serve<SummarizeReq, SummarizeResp>(
  'summarize',
  async (req) => ({ summary: summarize(req.text) }),
);

// Caller side: make a typed call with a deadline.
const caller = await MeshNode.create({ bindAddr: '127.0.0.1:0', psk });
// (handshake / join the mesh — see the harness note below)
const rpc = caller.rpc();
const resp = await rpc.call<SummarizeReq, SummarizeResp>(
  providerNodeId,          // a bigint
  'summarize',
  { text: '…' },
  { deadlineMs: 500 },
);
```

```python
from net_sdk import MeshNode

# Provider side: serve a capability.
provider = MeshNode("127.0.0.1:0", psk)
handle = provider.rpc().serve(
    "summarize", lambda req: {"summary": summarize(req["text"])}
)

# Caller side: make a typed call with a deadline.
caller = MeshNode("127.0.0.1:0", psk)
# (handshake / join the mesh — see the harness note below)
rpc = caller.rpc()
resp = rpc.call(
    provider_node_id, "summarize", {"text": "…"}, {"deadline_ms": 500}
)
```

```go
type SummarizeReq struct {
    Text string `json:"text"`
}
type SummarizeResp struct {
    Summary string `json:"summary"`
}

// Provider side: serve a capability. Error checks are elided.
provider, err := net.NewMeshNode(net.MeshConfig{BindAddr: "127.0.0.1:0", PskHex: psk})
providerRaw, err := net.NewMeshRpc(provider)
handle, err := net.TypedServe[SummarizeReq, SummarizeResp](
    net.NewTypedMeshRpc(providerRaw), "summarize",
    func(req SummarizeReq) (SummarizeResp, error) {
        return SummarizeResp{Summary: summarize(req.Text)}, nil
    },
)

// Caller side: make a typed call. The deadline is the context.
caller, err := net.NewMeshNode(net.MeshConfig{BindAddr: "127.0.0.1:0", PskHex: psk})
// (handshake / join the mesh — see the harness note below)
raw, err := net.NewMeshRpc(caller)
rpc := net.NewTypedMeshRpc(raw)
ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
defer cancel()
resp, err := net.TypedCall[SummarizeReq, SummarizeResp](
    ctx, rpc, providerNodeID, "summarize", SummarizeReq{Text: "…"},
)
```

The typed serve and call are the same primitive in every SDK, because each binding
wraps the same core: `serve_rpc_typed` / `call_typed` on the node in Rust,
`serve` / `call` on the handle `node.rpc()` returns in TypeScript and Python, and
`TypedServe` / `TypedCall` over a `*TypedMeshRpc` in Go (see
[Typed RPC with nRPC](/docs/guides/nrpc)). The call is typed on both ends, deadlined,
and cancellable; there is no separate RPC broker, sidecar, or IDL step.

The deadline is spelled differently in each: an absolute `Instant` in Rust,
`deadlineMs` / `deadline_ms` in milliseconds from now in TypeScript and Python, and
the `context.Context` in Go. Keep the handle the serve call returns. Rust
deregisters the service when the handle is dropped, and the other bindings
deregister when you close it.

### What a service takes and returns

Finding a provider tells you a service exists, not what it accepts or returns. A
provider can announce that too: the JSON Schema of the request and the response,
the codec, and a contract version. A caller reads them from its own capability
index, with `service_descriptor(node, service)` in Rust and the matching call in
each binding. The description is the provider's claim, not something the mesh
checks. See [Describing a service](/docs/guides/nrpc#describing-a-service).

### Protected services are absent, not filtered

An organization-scoped capability is not a public fold entry with the wrong
audience filter — it never enters the public fold at all. Its announcement is
sealed to exactly one audience's discovery key, so a caller outside that audience
cannot see the descriptor, let alone the provider. *Invisible, not refused* is the
whole design ([Organizations](/docs/concepts/organizations)). To invoke one, a
caller binds a credential set and uses the org facade's four shapes — `call` /
`call_streaming` / `call_client_stream` / `call_duplex` — against a service a
provider registered with `serve_org` / `serve_org_streaming` /
`serve_org_client_stream` / `serve_org_duplex`. The admission proof those carry,
and the lifetime rule that comes with it, are in
[Protected streaming](/docs/guides/protected-streaming).

### Discovering tools

The node filter above answers which machines fit. Tools are the second discovery
surface: the named operations peers have announced. It reads the same fold with the
same advisory semantics, as a snapshot plus a change stream, and every binding has
it:

```rust
use futures::StreamExt;

for t in mesh.list_tools(None) {                // baseline snapshot
    println!("{} {:?}", t.tool_id, t.tags);
}

let mut watch = mesh.watch_tools(None, None);   // pushed on fold mutation
while let Some(change) = watch.next().await {
    println!("{change:?}");
}
```

```typescript
import { listTools, watchTools } from '@net-mesh/sdk';

for (const t of listTools(node)) {              // baseline snapshot
  console.log(t.toolId, t.tags);
}

for await (const change of watchTools(node)) {  // pushed on fold mutation
  console.log(change);
}
```

```python
for t in node.list_tools():                     # baseline snapshot
    print(t.tool_id, t.tags)

async for change in node.watch_tools():         # pushed on fold mutation
    print(change)
```

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()

// rpc is the *net.TypedMeshRpc from the invoke step. The watch returns the baseline.
changes, errs, baseline, err := net.WatchTools(ctx, rpc, net.WatchOptions{})
if err != nil {
    log.Fatal(err)
}
for _, t := range baseline {
    fmt.Println(t.ToolID, t.Tags)
}
// When the watch ends it closes both channels, errs first, and either can
// still hold a buffered value: stop reading a channel once it closes, and
// stop the loop once both have.
for changes != nil || errs != nil {
    select {
    case c, ok := <-changes:                    // pushed on fold mutation
        if !ok {
            changes = nil
            continue
        }
        fmt.Println(c)
    case err, ok := <-errs:
        if !ok {
            errs = nil
            continue
        }
        log.Println("watch:", err)
    case <-ctx.Done():
        return
    }
}
```

The handle differs by binding. Rust, TypeScript and Python read tools from the
node; in Python that means the `MeshNode` methods, because the module-level
`net_sdk.list_tools` and `net_sdk.watch_tools` take the native handle and reject a
`MeshNode`. Go reads them through the RPC handle: `net.WatchTools` takes the
`*TypedMeshRpc` and returns the baseline with the two channels, and
`net.ListTools(rpc)` gives the snapshot alone. Python's watch is an async iterator,
so it needs an event loop.

The watch is **event-driven off the capability fold's change signal**, not a poll:
an idle mesh costs nothing, and a change arrives the moment the fold mutates. Each
binding takes an optional interval (the second argument in Rust, `intervalMs` in
TypeScript, `interval=` in seconds in Python, `WatchOptions.Interval` in Go). It is
a staleness ceiling (a safety-net re-diff), not a poll rate.

## A complete, runnable two-node loop today

The end-to-end wrap → discover → invoke loop across two nodes — including the
mesh handshake, owner-scope enforcement, and the invoke round-trip — is
demonstrated as a runnable test in `adapters/mcp/tests/wrap_end_to_end.rs`
(`wrap_discover_and_invoke_across_two_nodes`) and, for the MCP-host path,
`adapters/mcp/tests/serve_end_to_end.rs`
(`gateway_searches_describes_and_invokes_across_two_nodes`). Those are the
authoritative, copy-from templates for standing up two `Mesh` nodes, joining them,
and driving the loop — start there rather than assembling the handshake by hand.

## Invoke through an MCP host

If your agent lives in an MCP host, you don't make the typed call yourself — the
host calls the `net_invoke_capability` meta-tool exposed by
[`net-mesh mcp serve`](/docs/guides/expose-net-as-mcp), which performs the same nRPC
invocation under the hood, gated by the pin/consent flow.
