---
title: Typed RPC with nRPC
description: "Typed request/response over channels: unary, server-streaming, client-streaming and duplex calls on one primitive."
---
# Typed RPC with nRPC

nRPC layers request/response semantics on top of channels. Where the bus is fire-and-forget — you publish, subscribers pull — nRPC gives you a typed call that takes arguments, returns a result, and threads identity, capability targeting, cancellation, and tracing through the same primitive.

You use nRPC when the natural shape of an interaction is a call: a client asks a service for something, the service computes, the client gets an answer. You stay on the event bus when the natural shape is a stream that producer and consumer don't synchronize on. Both are first-class; they share the same routing, the same identity, and the same encryption.

## The shape of a call

Define a service as a typed request and response plus a string name that identifies the method on the mesh. The types only need to serialize to JSON: `serde` derives in Rust, interfaces in TypeScript, plain dicts in Python, structs with `json` tags in Go. The SDK's typed layer handles the wire encoding, the dispatch glue, and the request/response correlation. The encoding is JSON; Rust can select another per call via a `Codec`, and the other bindings are JSON-only:

```rust
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct EchoArgs {
    message: String,
}

#[derive(Serialize, Deserialize)]
struct EchoReply {
    echoed: String,
    received_at: u64,
}
```

```typescript
interface EchoArgs {
  message: string;
}

interface EchoReply {
  echoed: string;
  received_at: number;
}
```

```python
from typing import TypedDict

class EchoArgs(TypedDict):
    message: str

class EchoReply(TypedDict):
    echoed: str
    received_at: int
```

```go
type EchoArgs struct {
    Message string `json:"message"`
}

type EchoReply struct {
    Echoed     string `json:"echoed"`
    ReceivedAt uint64 `json:"received_at"`
}
```

The typed calls hang off the node in Rust (`mesh.serve_rpc_typed`, `mesh.call_typed`). The other bindings put them on a typed RPC handle that you build once per node and reuse: `node.rpc()` in TypeScript and Python, and `net.NewTypedMeshRpc` over `net.NewMeshRpc(node)` in Go. The snippets below call that handle `rpc`.

The service name (`"demo.echo"`) is a plain string that uniquely identifies the method on the mesh. Names use the same hierarchical convention as channels — `module.method` is conventional, but the grammar is yours.

## Serving and calling — unary

A server registers a handler against the service name. The substrate pulls requests off the underlying channel, deserializes the args, runs the handler, and publishes the response back to the caller's reply channel. The handler returns the reply on success. To fail the call, a Rust handler returns `Err(message)`; a TypeScript handler throws, a Python handler raises, and a Go handler returns an error:

```rust
use net_sdk::mesh_rpc::Codec;

let handle = mesh.serve_rpc_typed(
    "demo.echo",
    Codec::Json,
    |args: EchoArgs| async move {
        Ok::<_, String>(EchoReply {
            echoed: args.message,
            received_at: now_unix_ms(),
        })
    },
)?;
```

```typescript
const rpc = node.rpc(); // a TypedMeshRpc; hold one per node

const handle = rpc.serve<EchoArgs, EchoReply>('demo.echo', async (args) => ({
  echoed: args.message,
  received_at: Date.now(),
}));
```

```python
import time

rpc = node.rpc()  # a TypedMeshRpc; build one per node

def echo(args):
    return {"echoed": args["message"], "received_at": int(time.time() * 1000)}

handle = rpc.serve("demo.echo", echo)
```

```go
raw, err := net.NewMeshRpc(node)
if err != nil {
    return err
}
rpc := net.NewTypedMeshRpc(raw)

handle, err := net.TypedServe[EchoArgs, EchoReply](rpc, "demo.echo",
    func(args EchoArgs) (EchoReply, error) {
        return EchoReply{
            Echoed:     args.Message,
            ReceivedAt: uint64(time.Now().UnixMilli()),
        }, nil
    },
)
```

Registering is synchronous in every binding and returns a serve handle immediately. In Rust, dropping the handle unregisters the service. In TypeScript, Python and Go, call `handle.close()` (`handle.Close()` in Go) when you are done. A client calls the service by name:

```rust
use net_sdk::mesh_rpc::CallOptionsTyped;

let reply: EchoReply = mesh
    .call_service_typed(
        "demo.echo",
        &EchoArgs { message: "hello".into() },
        CallOptionsTyped::default(),
    )
    .await?;
```

```typescript
const reply = await rpc.callService<EchoArgs, EchoReply>('demo.echo', {
  message: 'hello',
});
```

```python
reply = rpc.call_service("demo.echo", {"message": "hello"})
```

```go
reply, err := net.TypedCallService[EchoArgs, EchoReply](
    ctx, rpc, "demo.echo", EchoArgs{Message: "hello"},
)
```

The call-by-service form (`call_service_typed`, `callService`, `call_service`, `TypedCallService`) consults the local capability index for nodes advertising the service and routes to one. To address a specific node instead, use the direct form with the target node id as the first argument: `call_typed(target_node_id, service, &request, opts)` in Rust, `rpc.call(targetNodeId, service, request, opts)` in TypeScript and Python, `net.TypedCall(ctx, rpc, targetNodeID, service, request)` in Go. It has the same typed shape and does no index lookup.

If no node advertises the service, the call fails with `RpcError::NoRoute`. When several nodes serve it, the call picks one per its `RoutingPolicy` (round-robin by default), skipping candidates the proximity graph reports unhealthy. Only Rust exposes the policy as a call option; the other bindings use the default. A handler that returns `Err(message)` comes back to the caller as `RpcError::ServerError { status, message, .. }` with `status == NRPC_TYPED_HANDLER_ERROR` (`0x8001`); a request body the handler can't deserialize surfaces the same way with `NRPC_TYPED_BAD_REQUEST` (`0x8000`), so callers can route validation failures and handler failures to different fall-back paths. Panics inside a handler are caught, counted on the server's `ServiceMetrics::handler_panics_total`, and surfaced to the caller as a server error rather than crashing the node.

The handler-error status differs outside Rust. A TypeScript, Python or Go handler that throws, raises or returns an ordinary error reaches the caller as a server error with the `Internal` status, not `NRPC_TYPED_HANDLER_ERROR`. To return an application status, throw `appError(code, body)` in TypeScript, raise `RpcAppError(code, body)` in Python, or return `net.AppError(code, body)` in Go. A request that will not decode is answered with `NRPC_TYPED_BAD_REQUEST` in every binding.

The caller sees the same failures in each language's own error type: `RpcError` variants in Rust, `RpcError` subclasses such as `RpcNoRouteError` and `RpcServerError` in Python, and `*net.RpcError` with a `Kind` field in Go. TypeScript rejects with a plain `Error` whose message starts with `nrpc:<kind>:`; pass it to `classifyError` from `@net-mesh/core/errors` to get the typed subclass.

## Streaming — server-streaming, client-streaming, duplex

Four call shapes share one wire and one typed surface. The unary case above is the simplest; the three streaming shapes layer on the same primitive.

**Server-streaming.** The handler pushes chunks into a typed response sink (`ResponseSinkTyped<Resp>` in Rust) instead of returning a single value, then returns normally to close the stream cleanly, or fails as a unary handler does to fail it. Useful for model inference with token streaming, file downloads with progress, or any case where one response would be too coarse:

```rust
use net_sdk::mesh_rpc::{CallOptionsTyped, Codec, ResponseSinkTyped};
use futures::StreamExt;

let handle = mesh.serve_rpc_streaming_typed(
    "tokens.generate",
    Codec::Json,
    |args: TokenArgs, sink: ResponseSinkTyped<String>| async move {
        for token in args.tokens {
            sink.send(&token)?; // push one chunk; Err(String) aborts the stream
        }
        Ok(())
    },
)?;

let mut stream = mesh
    .call_streaming_typed::<TokenArgs, String>(
        provider_node_id,
        "tokens.generate",
        &args,
        CallOptionsTyped::default(),
    )
    .await?;
while let Some(token) = stream.next().await {
    print!("{}", token?);
}
```

```typescript
const handle = rpc.serveStreaming<TokenArgs, string>(
  'tokens.generate',
  async (args, sink) => {
    for (const token of args.tokens) {
      sink.send(token); // push one chunk
    }
  },
);

const stream = await rpc.callStreaming<TokenArgs, string>(
  providerNodeId,
  'tokens.generate',
  args,
);
for await (const token of stream) {
  process.stdout.write(token);
}
```

```python
def generate(args, sink):
    for token in args["tokens"]:
        sink.send(token)  # push one chunk

handle = rpc.serve_streaming("tokens.generate", generate)

stream = rpc.call_streaming(provider_node_id, "tokens.generate", args)
for token in stream:
    print(token, end="")
```

```go
handle, err := net.TypedServeStreaming[TokenArgs, string](rpc, "tokens.generate",
    func(args TokenArgs, sink *net.TypedResponseSink[string]) error {
        for _, token := range args.Tokens {
            if err := sink.Send(token); err != nil { // push one chunk
                return err
            }
        }
        return nil
    },
)

stream, err := net.TypedCallStreaming[TokenArgs, string](
    ctx, rpc, providerNodeID, "tokens.generate", args, net.StreamOptions{},
)
if err != nil {
    return err
}
defer stream.Close()
for {
    token, ok, err := stream.Recv()
    if err != nil {
        return err
    }
    if !ok {
        break
    }
    fmt.Print(token)
}
```

The sink's plain send never waits. Each call has a 1024-chunk queue, and a handler that outruns its caller has the overflow dropped. Rust, TypeScript and Python also have a waiting form that parks until there is room (`send_wait`, `sendWait`, `send_wait`); Go has only `Send`.

**Client-streaming.** The caller sends a sequence of request chunks; the server returns one terminal response after the stream closes:

```rust
let mut call = mesh
    .call_client_stream_typed::<Chunk, UploadReceipt>(
        provider_node_id,
        "upload",
        CallOptionsTyped::default(),
    )
    .await?;
for chunk in file_chunks {
    call.send(&chunk).await?;
}
let receipt: UploadReceipt = call.finish().await?;
```

```typescript
const call = await rpc.callClientStream<Chunk, UploadReceipt>(
  providerNodeId,
  'upload',
);
for (const chunk of fileChunks) {
  await call.send(chunk);
}
const receipt = await call.finish();
```

```python
call = rpc.call_client_stream(provider_node_id, "upload")
for chunk in file_chunks:
    call.send(chunk)
receipt = call.finish()
```

```go
call, err := net.TypedCallClientStream[Chunk, UploadReceipt](
    ctx, rpc, providerNodeID, "upload", net.ClientStreamOptions{},
)
if err != nil {
    return err
}
defer call.Close()
for _, chunk := range fileChunks {
    if err := call.Send(chunk); err != nil {
        return err
    }
}
receipt, err := call.Finish()
```

The server-side handler (`serve_rpc_client_stream_typed`, `serveClientStream`, `serve_client_stream`, `TypedServeClientStream`) receives a typed request stream that decodes each inbound chunk — `RequestStreamTyped<Req>` in Rust; a chunk that fails to decode terminates the stream with a codec error, and the handler returns one terminal response (or fails) once the stream closes.

**Duplex.** Both sides send sequences of typed messages independently. Most useful for interactive sessions and long-running coordination:

```rust
let call = mesh
    .call_duplex_typed::<ChatMsg, ChatMsg>(
        provider_node_id,
        "chat",
        CallOptionsTyped::default(),
    )
    .await?;
let (mut sink, mut stream) = call.into_split();

tokio::spawn(async move {
    for msg in outgoing {
        sink.send(&msg).await.ok();
    }
    sink.finish_sending().await.ok();
});

while let Some(incoming) = stream.next().await {
    handle(incoming?);
}
```

```typescript
const call = await rpc.callDuplex<ChatMsg, ChatMsg>(providerNodeId, 'chat');
const [sink, stream] = await call.intoSplit();

const sending = (async () => {
  for (const msg of outgoing) {
    await sink.send(msg);
  }
  await sink.finish();
})();

for await (const incoming of stream) {
  handle(incoming);
}
await sending;
```

```python
import threading

call = rpc.call_duplex(provider_node_id, "chat")
sink, stream = call.into_split()

def send_all():
    for msg in outgoing:
        sink.send(msg)
    sink.finish()

threading.Thread(target=send_all, daemon=True).start()

for incoming in stream:
    handle(incoming)
```

```go
call, err := net.TypedCallDuplex[ChatMsg, ChatMsg](
    ctx, rpc, providerNodeID, "chat", net.DuplexOptions{},
)
if err != nil {
    return err
}
sink, stream, err := call.Split()
if err != nil {
    return err
}
defer sink.Close()
defer stream.Close()

go func() {
    for _, msg := range outgoing {
        if sink.Send(msg) != nil {
            return
        }
    }
    _ = sink.Finish()
}()

for {
    incoming, ok, err := stream.Recv()
    if err != nil {
        return err
    }
    if !ok {
        break
    }
    handle(incoming)
}
```

The split is `into_split` in Rust and Python, `intoSplit` in TypeScript and `Split` in Go. Split before handing the halves to separate tasks, threads or goroutines.

All four shapes ship across Rust, Node, Python (sync + async), Go, and C — in C through the `net_rpc.h` streaming verbs — with the same wire contract. A Python client can drive a Go duplex handler that talks to a Node server-streaming handler — cross-language interop is pinned by shared golden vectors in CI.

### The same four shapes, protected

Organization-scoped capabilities serve and call the *same four shapes* through a
different facade: a provider registers with `serve_org` (unary) or
`serve_org_streaming` / `serve_org_client_stream` / `serve_org_duplex`, and a caller
that has bound a credential set uses `call` / `call_streaming` / `call_client_stream`
/ `call_duplex`. Each carries a protected admission proof and obeys a materially
different lifetime rule — an omitted deadline is the facade's own default rather
than "wait forever," and a request past the provider's policy is refused at opening
— and no protected call retries underneath. The proof, the lifetime rule, and the
streaming-only refusals are in [Protected streaming](/docs/guides/protected-streaming).

## Describing a service

A served service announces its name and nothing else. A peer that discovers `summarize` learns that it exists, not that it takes `{ text }` and returns `{ summary }`. Caller and provider agree on the types because they share the code that defines them.

Describe a service to announce more. A description has four fields, and every one is optional:

| Field | What it says |
|---|---|
| Input schema | The JSON Schema of the request body |
| Output schema | The JSON Schema of the response body; for a streaming service, of one item |
| Codec | The codec the bodies travel in, such as `json` |
| Contract | A version of the service's contract, chosen by the provider |

In Rust, `service_descriptor_for` derives both schemas from the handler's types, and the `serve_rpc_*_described` calls describe and serve in one step. The other bindings take the schema as text:

```rust
use net_sdk::mesh_rpc::Codec;
use net_sdk::service_descriptor::service_descriptor_for;
use schemars::JsonSchema;

#[derive(Serialize, Deserialize, JsonSchema)]
struct SummarizeReq { text: String }
#[derive(Serialize, Deserialize, JsonSchema)]
struct SummarizeResp { summary: String }

let handle = mesh.serve_rpc_typed_described(
    "summarize",
    Codec::Json,
    service_descriptor_for::<SummarizeReq, SummarizeResp>().with_contract("2"),
    |req: SummarizeReq| async move {
        Ok::<_, String>(SummarizeResp { summary: summarize(&req.text) })
    },
)?;
```

```typescript
const REPLY = JSON.stringify({
  type: 'object',
  properties: { summary: { type: 'string' } },
  required: ['summary'],
});

const description = rpc.describeService('summarize', {
  outputSchema: REPLY,
  contract: '2',
});
const handle = rpc.serve<SummarizeReq, SummarizeResp>('summarize', summarize);
```

```python
import json

REPLY = json.dumps({
    "type": "object",
    "properties": {"summary": {"type": "string"}},
    "required": ["summary"],
})

description = rpc.describe_service("summarize", output_schema=REPLY, contract="2")
handle = rpc.serve("summarize", summarize)
```

```go
const reply = `{"type":"object","properties":{"summary":{"type":"string"}},` +
    `"required":["summary"]}`

description, err := raw.DescribeService("summarize", net.ServiceDescriptor{
    OutputSchema: reply,
    Codec:        "json",
    Contract:     "2",
})
if err != nil {
    return err
}
defer description.Close()
```

`service_descriptor_for` needs the SDK's `tool` feature. Describing and serving are independent, and either may come first: a description is announced while its service is served and the description is held. Closing it (dropping it, in Rust) withdraws the description and leaves the service running, announced by name alone. The TypeScript and Python typed wrappers only speak JSON, so they declare the `json` codec unless you name another; Go declares what you pass.

A peer reads a description from its own capability index, with no call to the provider:

```rust
if let Some(service) = mesh.service_descriptor(provider_node_id, "summarize") {
    println!("returns {:?}", service.output_schema);
    println!("contract {:?}", service.contract);
}
let providers = mesh.service_descriptors("summarize"); // one entry per provider
let services = mesh.node_services(provider_node_id);   // every service of one node
```

```typescript
const service = rpc.serviceDescriptor(providerNodeId, 'summarize');
if (service) {
  console.log(service.outputSchema, service.contract);
}
const providers = rpc.serviceDescriptors('summarize'); // [{ nodeId, service }]
const services = rpc.nodeServices(providerNodeId);     // [{ name, service }]
```

```python
service = rpc.service_descriptor(provider_node_id, "summarize")
if service is not None:
    print(service["output_schema"], service["contract"])
providers = rpc.service_descriptors("summarize")  # [(node_id, service)]
services = rpc.node_services(provider_node_id)    # [(name, service)]
```

```go
service, err := raw.ServiceDescriptor(providerNodeID, "summarize")
if err == nil && service != nil {
    fmt.Println(service.OutputSchema, service.Contract)
}
providers, err := raw.ServiceDescriptors("summarize") // one entry per provider
services, err := raw.NodeServices(providerNodeID)     // every service of one node
```

The lookup returns nothing when the node is not known to serve the service, and a description with every field empty when it serves it without describing it. Providers of one service may describe it differently; `service_descriptors` reports each as it is and never merges them.

**A description is the provider's claim.** The mesh carries it and checks its shape, not its truth: nothing compares a request or a reply against the schema. Treat it as you would any documentation from the peer, and validate what you receive if it matters.

What a description may hold:

- A schema is JSON Schema text of at most 64 KiB, and must parse as a JSON object or a boolean.
- A contract is 1 to 64 characters from `a-z`, `0-9`, `.`, `_` and `-`.
- A codec is 1 to 32 characters from the same set plus `+`.
- A description that breaks a limit is refused when you declare it, and nothing is announced.

Alongside the fields, a provider announces a **schema fingerprint**: 32 hex digits computed from the codec and both schemas. Whitespace and key order in the schema text do not change it, and the contract is not part of it. Two providers with the same fingerprint declared the same schemas. Each binding computes it for a description you hold (`ServiceDescriptor::fingerprint` in Rust, `serviceSchemaFingerprint`, `service_schema_fingerprint`, `net.ServiceSchemaFingerprint`), so a caller can compare what it was built against with what a provider announces.

Schemas derived in different languages differ in text even when the types agree, so their fingerprints differ too. When a service has providers in more than one language, compare the contract instead: it is whatever string the providers agree to announce.

A schema travels apart from the service's own announcement entry, so a peer can briefly hold the fingerprint before the schema arrives. Each binding tells you whether what it holds is complete: `fingerprint_matches()` in Rust, and a `whole` field elsewhere.

Three things a description does not do:

- **Old peers are unaffected.** A peer that predates descriptions still sees the service by name and calls it as before.
- **Private services are not described.** A service served to an organization keeps its description to itself; only public services announce one.
- **Schemas count toward the announcement.** A node's announcement has a size budget, and a description that would push it over is refused when you declare it.

On the command line, `net-mesh cap show` and `net-mesh cap nodes` list each service a node announces with its contract and schema fingerprint.

### Calling only providers on one contract

While providers are being upgraded, one service can have providers on two contracts at once. A caller can ask to be routed only to those on the contract it was written for. The request is a header on the call, like `net-where`, and it applies to every call that routes by service name:

```rust
use net_sdk::mesh_rpc::{CallOptionsExt, CallOptionsTyped};

let opts = CallOptionsTyped::default().with_contract("2")?;

let reply: SummarizeResp = mesh
    .call_service_typed("summarize", &SummarizeReq { text: "…".into() }, opts)
    .await?;
```

```typescript
import { contractHeader } from '@net-mesh/sdk';

const reply = await rpc.callService<SummarizeReq, SummarizeResp>(
  'summarize',
  { text: '…' },
  { requestHeaders: [contractHeader('2')] },
);
```

```python
from net_sdk import contract_header

reply = rpc.call_service(
    "summarize",
    {"text": "…"},
    {"request_headers": [contract_header("2")]},
)
```

The Go typed calls take no request headers, so Go cannot select by contract on a call. `with_schema_fingerprint`, `schemaFingerprintHeader` and `schema_fingerprint_header` select on the schema fingerprint the same way.

How selection behaves:

- **It is an exact match** on what a provider announced. Nothing compares schemas structurally: two providers whose schemas differ by one optional field have different fingerprints.
- **A call that names nothing is routed as before**, to any provider of the service.
- **A provider that does not describe the service is on no contract**, so a caller that names one is never routed to it.
- **No match is its own error.** When providers exist and none matches, the call fails with `RpcError::NoRoute` whose reason begins `no provider matches the selector` and says how many providers there are. A service nobody serves reports `no nodes advertise` instead. The prefix is exported as `SELECTOR_MISMATCH_REASON` in all three SDKs.
- **A value no provider could announce is refused** when the header is built.
- **It reflects discovery.** Selection uses what the caller has heard announced, as every routed call does. In Rust, `find_service_nodes_matching` returns the same providers without making a call.

Select on the contract when providers are written in more than one language. Their derived schemas differ in text, so their fingerprints differ even when the types agree.

### Checking calls against a description

Nothing checks a call against a description unless you ask. Either side can opt in, and each of four checks is switched on its own:

| Who | Checks | A mismatch |
|---|---|---|
| Provider | requests | is answered with status `0x8002`; the handler does not run |
| Provider | its own replies | is answered with status `0x8003`; the reply is withheld |
| Caller | its own requests | fails before anything is sent |
| Caller | replies | fails instead of returning the reply |

A provider switches its checks on when it serves. The service must be described first; the checks run against that description:

```rust
use net_sdk::service_validation::Checks;

// Describes, serves and checks in one step. Needs the SDK's `validate` feature.
let handle = mesh.serve_rpc_typed_validated(
    "summarize",
    Codec::Json,
    service_descriptor_for::<SummarizeReq, SummarizeResp>(),
    Checks::BOTH,
    |req: SummarizeReq| async move {
        Ok::<_, String>(SummarizeResp { summary: summarize(&req.text) })
    },
)?;
```

```typescript
rpc.describeService('summarize', { inputSchema: REQUEST, outputSchema: REPLY });
const handle = rpc.serve<SummarizeReq, SummarizeResp>('summarize', summarize, {
  validate: { requests: true, replies: true },
});
```

```python
rpc.describe_service("summarize", input_schema=REQUEST, output_schema=REPLY)
handle = rpc.serve(
    "summarize", summarize, check_requests=True, check_replies=True
)
```

```go
handle, err := net.TypedServeWithOptions(rpc, "summarize", summarize,
    net.ServeOptions{CheckRequests: true, CheckReplies: true})
```

A caller compiles a validator once, from what a provider announced or from a description it holds, and passes it to the calls it wants checked:

```rust
use net_sdk::service_validation::{Checks, ServiceValidator, ValidatedCallError};

let announced = mesh.service_descriptor(provider_node_id, "summarize").unwrap();
let validator = ServiceValidator::from_announced("summarize", &announced)?;

let reply: Result<SummarizeResp, _> = mesh
    .call_typed_validated(
        provider_node_id,
        "summarize",
        &SummarizeReq { text: "…".into() },
        CallOptionsTyped::default(),
        &validator,
        Checks::REPLIES,
    )
    .await;
if let Err(ValidatedCallError::Violation(violation)) = &reply {
    // Who checked (provider or caller) and which body (request or reply).
    eprintln!("{} check of the {} failed", violation.side, violation.direction);
}
```

```typescript
import { schemaViolation } from '@net-mesh/core/mesh_rpc';

const validator = rpc.serviceValidator(providerNodeId, 'summarize');
try {
  const reply = await rpc.call<SummarizeReq, SummarizeResp>(
    providerNodeId,
    'summarize',
    { text: '…' },
    { validate: { validator, replies: true } },
  );
} catch (err) {
  const violation = schemaViolation(err); // { side, direction, detail } | null
}
```

```python
from net.mesh_rpc import schema_violation

validator = rpc.service_validator(provider_node_id, "summarize")
try:
    reply = rpc.call(
        provider_node_id,
        "summarize",
        {"text": "…"},
        {"validate": {"validator": validator, "replies": True}},
    )
except RpcError as err:
    violation = schema_violation(err)  # {"side", "direction", "detail"} or None
```

```go
validator, err := raw.ServiceValidator(providerNodeID, "summarize")
if err != nil {
    return err
}
defer validator.Close()

reply, err := net.TypedCallValidated[SummarizeReq, SummarizeResp](
    ctx, rpc, providerNodeID, "summarize", SummarizeReq{Text: "…"},
    net.CallValidation{Validator: validator, Replies: true},
)
if violation := net.SchemaViolationOf(err); violation != nil {
    // violation.Provider, violation.Request, violation.Detail
}
```

To build a validator from a description you hold instead, use `ServiceValidator::compile`, `compileServiceValidator`, `ServiceValidator.compile` or `net.CompileServiceValidator`.

**Streams are checked item by item.** The response schema describes one item, and the same switches apply to a server-streaming call:

- A provider that checks its replies withholds the first item that fails and every item after it, and ends the stream there with status `0x8003`. It does not wait for the handler to return: the handler is cancelled, so one that ignores what its sink reports cannot keep a caller waiting. Items before the failing one were valid and have already gone out.
- A caller that checks replies gets the violation in place of the first item that fails, and the stream is cancelled there. Items before it were valid and have already been yielded.

In Rust the calls are `serve_rpc_streaming_typed_validated` and `call_streaming_typed_validated`. In TypeScript and Python the same `validate` options work on `serveStreaming` / `serve_streaming` and on the streaming calls. In Go, pass the options to `TypedServeStreamingWithOptions` and call `TypedCallStreamingValidated`. Client-streaming and duplex calls are not integrated; check each item with the validator yourself.

**A check you ask for is run or refused, never skipped.** In TypeScript and Python `validate` is an option on the call, so it can be passed to any call that takes options:

- **Retried and hedged calls run it** (`callWithRetry` / `call_with_retry`, `callWithHedgeTo` / `call_with_hedge_to`). The request is checked once, before the first attempt, and one that fails is not sent or retried. The reply that ends the call is checked before it is returned.
- **Client-streaming and duplex calls refuse it** (`callClientStream`, `callDuplex`, `call_client_stream`, `call_duplex`, sync and async) with an error, before anything is opened.
- **Go refuses the serve flags on the same shapes:** `ServeClientStreamWithOptions` and `ServeDuplexWithOptions` return `net.ErrChecksNotSupported` when `CheckRequests` or `CheckReplies` is set, and register nothing.

**How a violation reaches you.** It says which side checked and which body failed:

- **The provider's verdict** is a server error with status `0x8002` or `0x8003` whose message begins `net-schema-violation:request: ` or `net-schema-violation:reply: `. Every caller sees it, whether or not it validates anything itself.
- **The caller's own check** fails the call with the error a body it cannot send or accept already has: a codec error, encode for a request and decode for a reply, carrying the same marker.
- **One helper reads either back:** `ValidatedCallError::Violation` or `provider_violation` in Rust, `schemaViolation(err)` in TypeScript, `schema_violation(err)` in Python, `net.SchemaViolationOf(err)` in Go.

The status alone is not a violation. An application may use `0x8002` for its own ends, so the helpers require the marked message to agree with it.

What to know before switching it on:

- **Nothing is checked until a call or a service asks.** In Rust the code is also behind the SDK's `validate` feature, which is not part of `full`. The TypeScript, Python and Go bindings carry it in every build.
- **No language has a validator of its own.** The checks are one Rust implementation; the bindings forward to it.
- **JSON only.** A JSON Schema describes the JSON form of a value. A description that names another codec cannot be checked, and asking to is refused when the service is registered or the validator is built.
- **A check needs a schema.** Asking to check a direction the description has no schema for is refused, not ignored.
- **Schemas are compiled once**, when the service is registered or the validator is built.
- **A reply that fails the provider's own check is never delivered as a success.** It is the provider's fault, and the caller is told so.
- **Nothing of a withheld reply is quoted.** The verdict on a reply names the schema rule that failed (`the reply does not satisfy `/properties/summary/type``) and nothing from the reply itself: not the value, not a key it added. A verdict on a request does quote the request, whose only reader is the caller that sent it.
- **Announced schemas are untrusted.** A schema can only refer to itself: a `$ref` to a URL or a file is not fetched, and the schema is refused. `pattern` is matched in linear time; a pattern that needs lookaround or a backreference is refused.
- **A caller's validator needs the whole description.** A schema travels apart from the service's own entry, so building one from an announcement is refused until all of it has arrived.

### Generating types from a description

A caller that does not share the provider's code can generate the types instead. `net-mesh typegen` reads described services and writes TypeScript interfaces or Pydantic models, with a helper that calls the service by name:

```sh
net-mesh typegen generate --language ts --service summarize --out ./generated
net-mesh typegen snapshot --all-services --out ./services.snapshot
net-mesh typegen diff --from ./old.snapshot --to ./new.snapshot --exit-code
```

```typescript
import { callSummarize, SummarizeMeta } from './generated';

const reply = await callSummarize(rpc, { text: '…' }); // typed from the schema
console.log(SummarizeMeta.contract);                   // what the provider declared
```

```python
from generated.summarize import SummarizeRequest, call_summarize

reply = call_summarize(rpc, SummarizeRequest(text="…"))  # validated into the model
```

Services are opt-in there: a `typegen` run that names none generates tools only, as before. A snapshot pins the description, so generation is reproducible offline, and `typegen diff` reports a change of contract and flags a reply field that went away. The full flag surface is in the [CLI reference](/docs/reference/cli#net-mesh-typegen).

## Capability-targeted calls

The interesting cases come when you don't just want *any* server — you want a server that matches some capability. nRPC carries a serialized predicate alongside the call. Servers that opt into predicate-pushdown evaluate it against their local capability set; a mismatched server refuses the call without invoking the handler:

```rust
use net_sdk::capabilities::pred;
use net_sdk::mesh_rpc::{CallOptionsExt, CallOptionsTyped};

let predicate = pred!(and [
    pred!(exists "hardware.gpu"),
    pred!(semver_at_least "software.cuda", "12.0"),
]);

let opts = CallOptionsTyped::default().with_where(&predicate)?;

let reply: InferenceReply = mesh
    .call_service_typed(
        "inference.run",
        &InferenceArgs { prompt: "…".into() },
        opts,
    )
    .await?;
```

```typescript
import { p, tagKey, whereHeader } from '@net-mesh/sdk';

const predicate = p.and(
  p.exists(tagKey('hardware', 'gpu')),
  p.semverAtLeast(tagKey('software', 'cuda'), '12.0'),
);

const reply = await rpc.callService<InferenceArgs, InferenceReply>(
  'inference.run',
  { prompt: '…' },
  { requestHeaders: [whereHeader(predicate)] },
);
```

```python
from net_sdk import p, tag_key, where_header

predicate = p.and_(
    p.exists(tag_key("hardware", "gpu")),
    p.semver_at_least(tag_key("software", "cuda"), "12.0"),
)

reply = rpc.call_service(
    "inference.run",
    {"prompt": "…"},
    {"request_headers": [where_header(predicate)]},
)
```

The Go typed calls take no request headers, so Go cannot attach a predicate to a call.

The predicate ships in a `net-where:` request header. The receiver decodes it via `RpcContextExt::where_predicate()` and evaluates it against its own capability set; if it matches, the handler runs; if not, the call is refused. A call that matches no serving node fails with `RpcError::NoRoute`. This is how you build a service mesh without standing up a separate one — "route this call to a node with these capabilities" is a primitive, with no sidecar, no service-discovery layer, and no separate authentication step.

## Cancellation

Cancellation is a first-class substrate primitive. In Rust, reserve a token from the node handle, pair it with a call via `CallOptions::cancel_token`, and `cancel(token)` from any thread aborts the in-flight call cleanly — surfacing `RpcError::Cancelled` to the caller and emitting a CANCEL on the wire. The other bindings wrap the same token in their own idiom: an `AbortSignal` in TypeScript, a `Cancellable` in Python, the `context.Context` in Go. Honored uniformly by every call shape (unary, server-streaming, client-streaming, duplex):

```rust
use net_sdk::mesh_rpc::{CallOptions, CallOptionsTyped};

// `mesh` is shared as an `Arc<Mesh>`. Cancel tokens live on the
// underlying node handle.
let node = mesh.node_arc();
let token = node.reserve_cancel_token();

let call = tokio::spawn({
    let mesh = mesh.clone();
    async move {
        mesh.call_typed::<ExpensiveArgs, ExpensiveReply>(
            provider_node_id,
            "expensive.op",
            &args,
            CallOptionsTyped {
                raw: CallOptions {
                    cancel_token: Some(token),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
    }
});

// Some time later, from anywhere:
node.cancel(token);
```

```typescript
const controller = new AbortController();

const call = rpc.call<ExpensiveArgs, ExpensiveReply>(
  providerNodeId,
  'expensive.op',
  args,
  { signal: controller.signal },
);

// Some time later, from anywhere:
controller.abort(); // `call` rejects with an `nrpc:cancelled:` error
```

```python
import threading
from net.mesh_rpc import Cancellable, RpcCancelledError

cancel = Cancellable()

def run():
    try:
        rpc.call(provider_node_id, "expensive.op", args, {"cancel": cancel})
    except RpcCancelledError:
        pass  # cancelled by the caller

threading.Thread(target=run).start()

# Some time later, from any thread:
cancel.cancel()
```

```go
ctx, cancel := context.WithCancel(context.Background())

errc := make(chan error, 1)
go func() {
    _, err := net.TypedCall[ExpensiveArgs, ExpensiveReply](
        ctx, rpc, providerNodeID, "expensive.op", args,
    )
    errc <- err // context.Canceled once cancel() has fired
}()

// Some time later, from anywhere:
cancel()
```

The substrate registers the token's abort handle at construction and removes it on resolution. A cancel that arrives *before* the call's abort handle is registered (the gap between `reserve_cancel_token` and call construction) is held as a latched flag on an orphan entry; when the call later registers, it observes the flag and short-circuits to `RpcError::Cancelled` without ever publishing the REQUEST. Token reservations that never get used age out on an orphan TTL.

Idiomatic surfaces wrap the primitive in each binding:

- **Node:** `AbortSignal` end-to-end. Pass `signal` in the call options; `signal.abort()` cancels.
- **Python:** a `Cancellable` you pass in the call options as `{"cancel": handle}` and trip with `.cancel()`.
- **Go:** `context.Context`. Pass `ctx` to the call; `cancel()` cancels, and the call returns `ctx.Err()`.

All three lower to the same substrate token, so a TS client cancelling a call to a Python server is wire-equivalent to a Python client cancelling a call to a Go server. Power users can reserve tokens directly via the raw substrate surface for cross-call cancel sharing.

**A protected client reserves its own token.** An organization-scoped client is not the mesh node, so it carries its own reservation and trip: `OrgClient::reserve_cancel_token` and `.cancel(token)` in Rust, `reserve_cancel_token` / `.cancel` in Python, `MeshRpc.reserveCancelToken()` / `.cancelCall(token)` feeding `opts.cancelToken` in Node, a context watcher in Go, and the `net_org_reserve_cancel_token` / `net_org_cancel_call` pair in C. These seams take a deadline and a pre-reserved cancel token rather than the full call-options object, so `AbortSignal` / `Cancellable` do not reach them — Go bridges `ctx` with a watcher — and `0` for the token means *uncancellable*, never "cancel later."

## Observers and metrics

The mesh exposes an observer hook and a per-service metrics snapshot. The observer fires per call with a typed `RpcCallEvent`; the snapshot reports cumulative counters for every service the node has called or served:

```rust
use std::sync::Arc;
use net_sdk::mesh_rpc::{RpcCallEvent, RpcObserver};

struct MetricsSink;

impl RpcObserver for MetricsSink {
    fn on_call(&self, evt: RpcCallEvent) {
        // evt.method, evt.latency_ms, evt.status, evt.request_bytes, …
        record(&evt.method, evt.latency_ms, &evt.status);
    }
}

mesh.set_rpc_observer(Some(Arc::new(MetricsSink)));

let snap = mesh.rpc_metrics_snapshot();
for svc in &snap.services {
    println!("{}: {} calls", svc.service, svc.calls_total);
}
```

```typescript
rpc.setObserver((evt) => {
  // evt.method, evt.latencyMs, evt.status, evt.requestBytes, …
  record(evt.method, evt.latencyMs, evt.status.kind);
});

const snap = rpc.metricsSnapshot();
for (const svc of snap.services) {
  console.log(`${svc.service}: ${svc.callsTotal} calls`);
}
```

```python
def on_call(evt):
    # evt.method, evt.latency_ms, evt.status, evt.request_bytes, …
    record(evt.method, evt.latency_ms, evt.status)

rpc.set_observer(on_call)

snap = rpc.metrics_snapshot()
for svc in snap.services:
    print(f"{svc.service}: {svc.calls_total} calls")
```

```go
err := net.SetObserver(rpc, func(evt net.RpcCallEvent) {
    // evt.Method, evt.LatencyMs, evt.Status, evt.RequestBytes, …
    record(evt.Method, evt.LatencyMs, evt.Status)
})
if err != nil {
    return err
}

snap, err := net.MetricsSnapshot(rpc)
if err != nil {
    return err
}
for _, svc := range snap.Services {
    fmt.Printf("%s: %d calls\n", svc.Service, svc.CallsTotal)
}
```

Pass `null`, `None` or `nil` to clear the observer. In Go the observer is process-wide: installing one on any handle replaces the one that was active.

`RpcCallEvent` carries the method name, the caller/callee node ids, request/response byte counts, latency in milliseconds, a `direction` (`Outbound` / `Inbound` — v1 fires `Outbound` only), and a `status` tagged enum (`Ok` / `Error(message)` / `Timeout` / `Canceled`). The observer swap is atomic mid-call, so a Prometheus exporter or a structured-log sink can be installed and torn down without disrupting in-flight work.

Critically, the substrate calls `on_call` **inline on the dispatch thread**, so a native Rust observer must itself be cheap — push into your own bounded channel or lock-free ring, don't block. Every language binding ships a ready-made trampoline (`ObserverChannel`) that does exactly this: each event is `try_send`'d onto a 1024-slot bounded mpsc drained by a worker task, so a slow callback — a disk-flushing logger, a network-pinning metrics exporter — can't pin the dispatch thread. When the buffer is full the event is dropped and a process-global `observer_dropped_total` counter increments, so dashboards can detect observer back-pressure.

The same shape exists in every binding: `setObserver` / `set_observer` / `SetObserver` plus `metricsSnapshot` / `metrics_snapshot` / `MetricsSnapshot`. Go consumers additionally get a `net_rpc_observer_dropped_total() -> u64` FFI symbol (and an `observer_dropped_total` field on the JSON snapshot) for monitoring without paying the decode cost on the snapshot path.

## Resilience

A plain call makes exactly one attempt and surfaces a typed error for everything else. When you want automatic re-issue on transient failures, the Rust, TypeScript and Python SDKs ship a resilience layer that wraps the base call with bounded retries and exponential backoff. Build a `RetryPolicy` from its defaults, override the fields you care about, and call the retrying form (`call_typed_with_retry`, `callWithRetry`, `call_with_retry`):

```rust
use std::time::{Duration, Instant};
use net_sdk::mesh_rpc::{CallOptions, CallOptionsTyped};
use net_sdk::mesh_rpc_resilience::RetryPolicy;

let policy = RetryPolicy {
    max_attempts: 3,
    initial_backoff: Duration::from_millis(50),
    ..RetryPolicy::default()
};

let opts = CallOptionsTyped {
    raw: CallOptions {
        deadline: Some(Instant::now() + Duration::from_secs(5)),
        ..Default::default()
    },
    ..Default::default()
};

let reply: EchoReply = mesh
    .call_typed_with_retry::<EchoArgs, EchoReply>(
        provider_node_id,
        "demo.echo",
        &args,
        opts,
        &policy,
    )
    .await?;
```

```typescript
import { RetryPolicy } from '@net-mesh/core/mesh_rpc';

const policy = new RetryPolicy({ maxAttempts: 3, initialBackoffMs: 50 });

const reply = await rpc.callWithRetry<EchoArgs, EchoReply>(
  providerNodeId,
  'demo.echo',
  args,
  { deadlineMs: 5000 },
  policy,
);
```

```python
from net.mesh_rpc import RetryPolicy

policy = RetryPolicy(max_attempts=3, initial_backoff_ms=50)

reply = rpc.call_with_retry(
    provider_node_id,
    "demo.echo",
    args,
    policy,
    {"deadline_ms": 5000},
)
```

The argument order differs: the policy comes last in Rust and TypeScript, and before the options in Python. Go has no retry, hedge or circuit-breaker helper; wrap `net.TypedCall` in your own loop.

By default the policy retries timeouts, transport failures, and transient server errors (internal / backpressure); it leaves `NoRoute`, codec, capability-denied, cancellation, and application handler errors alone — retrying a `bad request` forever is not recovery. It also leaves an error alone when the handler already ran and only its large reply was lost, because a retry would run the handler again: such an error has the response header `nrpc-handler-ran` in Rust (`RpcError::handler_ran()`), `handlerRan` in TypeScript (`handlerRan(err)` from `@net-mesh/core/errors`, for a raw error too) and `handler_ran` in Python. Handler application codes must sit in `0x8000`–`0xFFFF`: a handler that returns a lower code has it clamped to `Internal`, so a misbanded code surfaces as a retryable `internal` and this default policy retries it. Override the classifier with `RetryPolicy::with_retryable` in Rust, or the `retryable` field of the policy in TypeScript and Python. In Rust the deadline lives on `opts.raw.deadline` (an absolute `Instant`) and does *not* advance across retries, so the total wall-clock window is bounded by the initial deadline plus the sum of backoffs. In TypeScript and Python the deadline is `deadlineMs` / `deadline_ms`, a duration counted from the start of each attempt, so every retry gets the full window again. Sibling helpers — a hedged call that races a backup provider (`call_service_typed_with_hedge` in Rust, `callWithHedgeTo` / `call_with_hedge_to` over an explicit target list in TypeScript and Python) and `CircuitBreaker` (fast-fail a sick target) — compose the same way; see [Recover a Failed Workflow](/docs/guides/recover-failed-workflow).

## AI tool calling

Every typed nRPC service can also expose itself as an LLM-callable tool. A tool registered as `web_search` IS the nRPC service at `web_search` IS the announcement carrying the `ai-tool:web_search` and `nrpc:web_search` capability tags — one identifier, one source of truth, no separate registry.

```rust
use net_sdk::macros::tool;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(JsonSchema, Deserialize, Serialize)]
struct WebSearchArgs { query: String }

#[derive(JsonSchema, Deserialize, Serialize)]
struct WebSearchReply { hits: Vec<String> }

#[tool(
    name = "web_search",
    description = "Search the public web and return ranked results.",
    tag = "web",
)]
async fn web_search(args: WebSearchArgs) -> Result<WebSearchReply, String> {
    let hits = run_query(&args.query).await.map_err(|e| e.to_string())?;
    Ok(WebSearchReply { hits })
}

// The macro derives the JSON Schema from `WebSearchArgs`/`WebSearchReply`
// and generates `web_search_descriptor()` + `web_search_register(mesh)`
// alongside the function. Register on a live mesh:
let handle = web_search_register(&mesh)?;
```

```typescript
import { addToolCapabilitiesToAnnounce, descriptorFrom, serveTool } from '@net-mesh/sdk';

const options = {
  name: 'web_search',
  description: 'Search the public web and return ranked results.',
  tags: ['web'],
};

const handle = serveTool(rpc, options, async (args: { query: string }) => {
  return { hits: await runQuery(args.query) };
});

// Serving does not announce. Publish the tool so peers can discover it:
await node.announceCapabilities(
  addToolCapabilitiesToAnnounce({ tags: [] }, [descriptorFrom(options)]),
);
```

```python
from net_sdk import add_tool_capabilities_to_announce, descriptor_for, serve_tool

descriptor = descriptor_for(
    "web_search",
    description="Search the public web and return ranked results.",
    tags=["web"],
)

def web_search(args):
    return {"hits": run_query(args["query"])}

handle = serve_tool(rpc, descriptor, web_search)

# Serving does not announce. Publish the tool so peers can discover it:
caps = add_tool_capabilities_to_announce({"tags": []}, [descriptor])
node.announce_capabilities(caps)
```

```go
desc, err := net.DescriptorFor(net.ToolOptions{
    Name:        "web_search",
    Description: "Search the public web and return ranked results.",
    Tags:        []string{"web"},
})
if err != nil {
    return err
}

handle, err := net.RegisterTool[WebSearchArgs, WebSearchReply](rpc, desc,
    func(args WebSearchArgs) (WebSearchReply, error) {
        hits, err := runQuery(args.Query)
        return WebSearchReply{Hits: hits}, err
    },
)
if err != nil {
    return err
}

// Registering does not list the tool. Announce its discovery tags, and a
// Tools entry: that entry is what a peer's ListTools reads.
wire := net.AddToolCapabilitiesToAnnounce(
    net.CapabilitySetWire{}, []net.ToolDescriptor{desc},
)
err = node.AnnounceCapabilities(net.CapabilitySet{
    Tags: wire.Tags,
    Tools: []net.ToolCaps{{
        ToolID: desc.ToolID, Name: desc.Name, Version: desc.Version,
        Stateless: true,
    }},
})
```

Only the Rust macro derives the JSON Schemas from the argument and reply types. The other bindings take them as explicit `inputSchema` / `input_schema` / `InputSchema` and matching output fields on the tool options; the snippets above omit them.

In Rust, the `serve_tool` registration behind `web_search_register` is atomic: the descriptor insert into the capability fold, the `nrpc:web_search` service registration, the `ai-tool:web_search` discovery tag, and the lazily auto-installed `tool.metadata.fetch` RPC for fetching oversized JSON Schemas all succeed together or none do. Dropping the returned handle reverses the descriptor insert and the handler registration in the same way.

The other bindings split that step in two. `serveTool`, `serve_tool` and `RegisterTool` register the handler and the `tool.metadata.fetch` service, and the handle's `close()` reverses that. They do not announce the tool as a tool. Registering the handler already advertises its `nrpc:` service tag, so a peer that knows the name can call it; what is missing until you merge the descriptor into the node's capability announcement is the `ai-tool:` tag and the listing, so no peer can discover it. Go's announcement carries the `ai-tool:` tag and a `Tools` entry without the schema metadata; see [Announce a capability](/docs/sdk/go/announce).

**Discovering tools.** Listing tools walks the capability fold in-memory and returns `ToolDescriptor`s. There's no RPC fan-out, no central registry — the fold already aggregates every node's capabilities, so tool discovery just reads it:

```rust
let tools = mesh.list_tools(None); // None = every tool the local fold has seen
for tool in tools {
    println!("{} (v{}) — {} nodes", tool.tool_id, tool.version, tool.node_count);
}
```

```typescript
import { listTools } from '@net-mesh/sdk';

for (const tool of listTools(node)) {
  console.log(`${tool.toolId} (v${tool.version}) — ${tool.nodeCount} nodes`);
}
```

```python
for tool in node.list_tools():
    print(f"{tool.tool_id} (v{tool.version}) — {tool.node_count} nodes")
```

```go
tools, err := net.ListTools(rpc)
if err != nil {
    return err
}
for _, tool := range tools {
    fmt.Printf("%s (v%s) — %d nodes\n", tool.ToolID, tool.Version, tool.NodeCount)
}
```

Listing is synchronous. In Rust `list_tools` takes an `Option<&TagMatcher>` (pass `None` for "any", or a matcher to scope by tag / region / subnet); the other bindings return every tool and you filter the result. `watch_tools` (`watchTools`, `WatchTools`) is the streaming sibling — it emits `ToolListChange` events as tools appear, disappear, or change publisher count. Subnet visibility, capability auth, and region filtering all inherit from the existing fold and `TagMatcher` plumbing.

**Watching another node's view.** `watch_tools` reads your own node's fold. The `tool.watch` service is the remote form: a server-streaming nRPC subscription that relays another node's fold deltas to you. Every `serve_tool*` call auto-installs it, so you rarely install it by hand — `serve_tool_watch()` exists for the one case that isn't covered, a node acting as a pure discovery relay that serves no tools of its own.

The protocol is one JSON `WatchToolsRequest` (`{ matcher?, interval_ms? }`) in, one `ToolWatchFrame` per chunk out, opened with `call_streaming_typed`. `interval_ms` is a debounce *ceiling*, not a poll interval; omit it for pure event-driven delivery.

The part worth designing around is the resync contract. Deltas ride a bounded per-subscriber buffer, and a subscriber that falls behind has its queued deltas **dropped** and receives a single `Resync` frame instead. A delta is never lost silently, but it is lost — on `Resync` you must discard your accumulated view and re-baseline from your own local `list_tools`, because the capability fold is mesh-replicated and there is no remote list service to call. Frames after a resync resume normal delta semantics, and a delta already reflected in your fresh baseline is expected, so **make your apply idempotent**.

The binding surfaces are all event-driven: TypeScript's `watchTools` returns an `AsyncIterable<ToolListChange>`, and the Python, Go, and C equivalents mirror the Rust shape. Authorization rides the ordinary callee-side capability gate on `nrpc:tool.watch`.

**Calling a tool.**

```rust
let reply: WebSearchReply = mesh.call_tool("web_search", &args).await?;
```

```typescript
import { callTool } from '@net-mesh/sdk';

const reply = await callTool<WebSearchArgs, WebSearchReply>(rpc, 'web_search', args);
```

```python
from net_sdk import call_tool

reply = call_tool(rpc, "web_search", args)
```

```go
reply, err := net.CallTool[WebSearchArgs, WebSearchReply](
    ctx, rpc, "web_search", args,
)
```

Outside Rust the first argument is the typed RPC handle, not the node.

For streaming tools — model token generation, file download with progress, log tails — serve the tool through the streaming registration (`serve_tool_streaming`, `serveToolStreaming`, `RegisterStreamingTool`). The Rust handler returns a `Stream<Item = ToolEvent>`, the TypeScript handler is an async generator, the Python handler is a generator, and the Go handler writes events to a sink:

```rust
use net_sdk::tool::{metadata_for, ToolEvent};
use futures::stream;

// `SummarizeArgs` / `SummarizeReply` derive `JsonSchema` + serde, as above.
let descriptor = metadata_for::<SummarizeArgs, SummarizeReply>("summarize")
    .description("Summarize text, streaming tokens as they generate.")
    .streaming(true)
    .build();

let handle = mesh.serve_tool_streaming(descriptor, |args: SummarizeArgs| async move {
    stream::unfold(initial_state(args), |state| async move {
        let (token, next) = generate_next_token(state).await?;
        let event = ToolEvent::Delta { data: serde_json::json!({ "token": token }) };
        Some((event, next))
    })
})?;
```

```typescript
import { serveToolStreaming, type ToolEvent } from '@net-mesh/sdk';

const handle = serveToolStreaming(
  rpc,
  {
    name: 'summarize',
    description: 'Summarize text, streaming tokens as they generate.',
  },
  async function* (args: SummarizeArgs): AsyncGenerator<ToolEvent> {
    for await (const token of generateTokens(args)) {
      yield { type: 'delta', data: { token } };
    }
    yield { type: 'result', data: {} };
  },
);
```

```python
from net_sdk import serve_tool_streaming

def summarize(args):
    for token in generate_tokens(args):
        yield {"type": "delta", "data": {"token": token}}
    yield {"type": "result", "data": {}}

handle = serve_tool_streaming(
    rpc,
    "summarize",
    summarize,
    description="Summarize text, streaming tokens as they generate.",
)
```

```go
desc, err := net.DescriptorFor(net.ToolOptions{
    Name:        "summarize",
    Description: "Summarize text, streaming tokens as they generate.",
})
if err != nil {
    return err
}

handle, err := net.RegisterStreamingTool[SummarizeArgs](rpc, desc,
    func(args SummarizeArgs, sink *net.TypedResponseSink[net.ToolEvent]) error {
        for _, token := range generateTokens(args) {
            data, _ := json.Marshal(map[string]string{"token": token})
            event := net.ToolEvent{Type: net.ToolEventDelta, Data: data}
            if err := sink.Send(event); err != nil {
                return err
            }
        }
        done := net.ToolEvent{Type: net.ToolEventResult, Data: []byte(`{}`)}
        return sink.Send(done)
    },
)
```

A streaming handler must emit exactly one terminal result or error event (`ToolEvent::Result` / `ToolEvent::Error` in Rust, `type: "result"` / `type: "error"` elsewhere), as its last event. If it ends without one, the SDK synthesizes an error event with code `missing_terminal`, so a caller can rely on seeing a terminal envelope. The "exactly one, last" half is the handler's job, not enforced: Rust's server stops reading the handler at its first terminal event, but the TypeScript, Python and Go wrappers forward whatever the handler sends after it, on both the serving and the calling side. Stop reading at the first terminal envelope. On the caller side, the streaming call yields the envelopes as they arrive:

```rust
use futures::StreamExt;

let mut stream = mesh.call_tool_streaming("summarize", &args).await?;
while let Some(event) = stream.next().await {
    match event? {
        ToolEvent::Delta { data }              => print!("{data}"),
        ToolEvent::Progress { pct, .. }        => update_spinner(pct),
        ToolEvent::Result { data }             => { let _ = data; break }
        ToolEvent::Error { code, message, .. } => eprintln!("{code}: {message}"),
        ToolEvent::Start { .. }                => {}
    }
}
```

```typescript
import { callToolStreaming } from '@net-mesh/sdk';

for await (const event of callToolStreaming(rpc, 'summarize', args)) {
  switch (event.type) {
    case 'delta':
      process.stdout.write(JSON.stringify(event.data));
      break;
    case 'progress':
      updateSpinner(event.pct);
      break;
    case 'error':
      console.error(`${event.code}: ${event.message}`);
      break;
    case 'result':
    case 'start':
      break;
  }
}
```

```python
from net_sdk import call_tool_streaming

for event in call_tool_streaming(rpc, "summarize", args):
    match event["type"]:
        case "delta":
            print(event["data"], end="")
        case "progress":
            update_spinner(event.get("pct"))
        case "error":
            print(f"{event['code']}: {event['message']}")
        case "result" | "start":
            pass
```

```go
stream, err := net.CallToolStreaming[SummarizeArgs](ctx, rpc, "summarize", args)
if err != nil {
    return err
}
defer stream.Close()
for {
    event, ok, err := stream.Recv()
    if err != nil {
        return err
    }
    if !ok {
        break
    }
    switch event.Type {
    case net.ToolEventDelta:
        fmt.Print(string(event.Data))
    case net.ToolEventProgress:
        updateSpinner(event.Pct)
    case net.ToolEventError:
        fmt.Fprintf(os.Stderr, "%s: %s\n", event.Code, event.ErrMsg)
    }
}
```

The `ToolEvent` envelope is a tagged enum every streaming handler emits per chunk: `start` (fires once on open), `progress` (coarse progress for spinners), `delta` (partial output), `result` (terminal success), `error` (terminal failure). Unary tools synthesize a single `result` envelope under the hood. The convention lets every adapter (OpenAI / Anthropic / Gemini / MCP / your own) lower envelopes into the framework's native streaming protocol without per-pair negotiation.

**Format translators.** The `tool` module in every binding — `net_sdk::tool::formats` (Rust), `@net-mesh/core/tool` (Node, re-exported by `@net-mesh/sdk`), `net.tool` (Python, re-exported by `net_sdk`), and package-level functions such as `net.ToOpenAITool` in Go — ships pure-function translators from `ToolDescriptor` to each major provider's tool schema:

```rust
use net_sdk::tool::formats::openai;

let tools = mesh.list_tools(None); // sync — reads the local fold
let openai_tools: Vec<_> = tools.iter().map(openai::to_openai_tool).collect();
// Hand `openai_tools` to your OpenAI client; when the model emits a
// tool call, pipe it back through `openai::lower_openai_tool_call(&call)`
// to get a spec (`name`, `arguments_json`) for `mesh.call_tool`.
```

```typescript
import { listTools, openai } from '@net-mesh/sdk';

const tools = listTools(node); // sync — reads the local fold
const openaiTools = tools.map(openai.toOpenaiTool);
// Hand `openaiTools` to your OpenAI client; when the model emits a
// tool call, pipe it back through `openai.lowerOpenaiToolCall(call)`
// to get a spec (`name`, `argumentsJson`) for `callTool(rpc, ...)`.
```

```python
from net_sdk import openai

tools = node.list_tools()  # sync — reads the local fold
openai_tools = [openai.to_openai_tool(tool) for tool in tools]
# Hand `openai_tools` to your OpenAI client; when the model emits a
# tool call, pipe it back through `openai.lower_openai_tool_call(call)`
# to get a spec (`name`, `arguments_json`) for `call_tool(rpc, ...)`.
```

```go
tools, err := net.ListTools(rpc) // sync — reads the local fold
if err != nil {
    return err
}
openaiTools := make([]map[string]interface{}, 0, len(tools))
for _, tool := range tools {
    openaiTools = append(openaiTools, net.ToOpenAITool(tool))
}
// Hand `openaiTools` to your OpenAI client; when the model emits a
// tool call, pipe it back through `net.LowerOpenAIToolCall(call)`
// to get a spec (`Name`, `ArgumentsJSON`) for `net.CallTool`.
```

No transitive dependency on any provider SDK — translators emit plain JSON, the user wires the output into their own model client. Cross-language byte-equality is pinned by golden vectors in CI, so a Python translator's output for a given descriptor matches the equivalent Rust / Node / Go translator's output to the byte.

## When to use nRPC vs. the bus

nRPC and the event bus solve different shapes. Reach for nRPC when the natural unit of work is a synchronous call with an answer the caller will wait for. Reach for the bus when the natural unit of work is a stream the producer doesn't track. Both share the underlying transport, identity, and authorization, so a system can — and usually does — use both.

A typical service uses the bus for telemetry (no caller to answer to), nRPC for control-plane operations (the caller wants to know whether the command worked), and a CortEX fold for the state that ties the two together (the call writes an event, the fold materializes a queryable view of the result). All three speak the same underlying primitives.
