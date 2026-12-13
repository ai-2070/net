## Invoke it — Go

### Call a tool

```go
import "context"

type WebSearchReq struct {
    Query string `json:"query"`
}
type WebSearchResp struct {
    Results []string `json:"results"`
}

raw, err := net.NewMeshRpc(node)
if err != nil {
    log.Fatal(err)
}
rpc := net.NewTypedMeshRpc(raw)

resp, err := net.CallTool[WebSearchReq, WebSearchResp](
    context.Background(),
    rpc,
    "web_search",
    WebSearchReq{Query: "how does the capability fold work"},
)
if err != nil {
    log.Fatal(err)
}
fmt.Println(resp.Results)
```

`CallTool[Req, Resp](ctx, rpc, toolID, request)` takes the **`*TypedMeshRpc`**.
`NewMeshRpc` gives you a `*MeshRpc`; the extra `NewTypedMeshRpc` wrap is not
optional and the compiler will say so.

`CallToolStreaming[Req]` returns a `*ToolEventStream` for tools that emit multiple
chunks — drain it with `Recv()` until `ok` is false.

### Deadlines are the context

Go is the only binding where the deadline is not an option field. It is the
`context.Context` you already have:

```go
ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
defer cancel()

resp, err := net.CallTool[WebSearchReq, WebSearchResp](ctx, rpc, "web_search", req)
```

Cancelling the context mid-stream closes the underlying stream and emits CANCEL on
the wire, so `ctx` is the cancellation path as well as the deadline.

### Serve and call over nRPC directly

```go
handle, err := net.TypedServe[SummarizeReq, SummarizeResp](
    rpc, "summarize",
    func(req SummarizeReq) (SummarizeResp, error) {
        return SummarizeResp{Summary: req.Text[:min(40, len(req.Text))]}, nil
    },
)
if err != nil {
    log.Fatal(err)
}
defer handle.Close()

resp, err := net.TypedCall[SummarizeReq, SummarizeResp](
    ctx, rpc, providerNodeID, "summarize", SummarizeReq{Text: "…"},
)
```

`TypedCall` pins a node id; `TypedCallService` resolves by service name through the
capability index, which is what makes failover to a standby possible. `CallTool`
is a thin wrapper over `TypedCallService`.

### The protected variant

Organization-scoped calls bind a credential set once and carry an admission proof.
The caller uses `CallBytes` (unary) or the three streaming methods, which return
the shared nRPC handles; the provider registers the matching serve verbs:

```go
client, err := net.NewOrgClient(node, creds)   // bind once, consumes creds
if err != nil {
    log.Fatal(err)
}
defer client.Close()

resp, err := client.CallBytes(ctx, "summarize", req)          // unary
stream, err := client.CallStreaming(ctx, "summarize", req)     // server-stream
call, err := client.CallClientStream(ctx, "upload")            // client-stream
duplex, err := client.CallDuplex(ctx, "chat")                  // duplex

handle, err := net.ServeOrgStreaming(node, "summarize",
    net.OrgAccessSameOrg, handler)
```

`ctx` is still the deadline and cancellation path: on the streaming calls an
omitted deadline is the facade's own default, never "no deadline," and a context
watcher fires the pre-reserved token so cancelling `ctx` drops the in-flight call. Failures are
`*net.OrgError` — branch on `.Kind`, or `.IsLocal()` for "did anything leave this
process" — except a cancellation you initiated, which surfaces as `ctx.Err()`. See
[Protected streaming](/docs/guides/protected-streaming).

### A typed application error

```go
body := []byte(`{"error":"invalid_request"}`)
return SummarizeResp{}, net.AppError(net.NrpcTypedBadRequest, body)
```

`AppError(code, body)` is how a handler returns a typed application status rather
than an opaque failure. **Any other error a handler returns surfaces as
`Internal`**, so a handler that returns a bare `fmt.Errorf` has thrown away the
distinction the caller needs to decide whether to retry. The `code` must be in
the application band `0x8000`–`0xFFFF` (the `NrpcTyped*` constants start at
`0x8000`); a lower code is clamped and also surfaces as `Internal`.

**On the caller side, Go gives you the status code as a field and the body as
text.** `RpcError` carries `Kind` (a coarse transport-level discriminator:
`no_route`, `timeout`, `server_error`, `transport`, `codec_encode`,
`codec_decode`, `capability_denied`, `cancelled`, `unknown`), `Message`, and
`Status` — a `*uint16` holding the handler's status code on a `server_error`
and nil for every other kind. The body
arrives inside `Message`, so a Go caller that needs to branch on it has to parse
the string. Rust preserves the structured shape.

A cancellation you caused does not arrive as an `RpcError`. When your context's
cancel is what ends the call, it surfaces as Go's `context.Canceled` or
`context.DeadlineExceeded` — so check the context error first and `errors.As`
into `*RpcError` second. Cancellation is best-effort: a response or a native
timeout that lands before the cancel takes effect still wins, so a call can
return a result or a `timeout` kind after your context is done. The
`cancelled` kind is what is left: a call cancelled from the mesh side, or torn
down, while your context was still live.

That holds for a unary call, for opening a stream, and for `RpcStream.Recv` on a
server stream already open: a `Recv` your cancel wakes returns the context's
error, and so does every `Recv` after it. It does not return `ErrStreamDone`,
because a cancelled stream was cut short and is not a clean end. The reverse
also holds: a context cancelled only after you `Close` the stream, or after it
ended, cut nothing short, and `Recv` keeps returning `ErrStreamDone`.

`TypedServe` already does this for you on a request that will not unmarshal: the
caller gets `Application(NrpcTypedBadRequest)` with
`{"error":"invalid_request","detail":…}`, which is the same contract every binding
on this spine implements.

### Verify it worked

```go
resp, err := net.CallTool[WebSearchReq, WebSearchResp](
    ctx, rpc, "web_search", WebSearchReq{Query: "ping"},
)
if err != nil {
    log.Fatal(err)
}
if len(resp.Results) == 0 {
    log.Fatal("the provider answered, but with nothing")
}
fmt.Printf("invoked: %d result(s)\n", len(resp.Results))
```

The Go binding has no live-mesh `RegisterTool` + `CallTool` test yet — the
descriptor, merge and codec helpers are unit-tested and the round trip is not. Run
this against a Rust or TypeScript provider if you want the strongest signal.

Next: [Watch the event stream](/docs/sdk/go/watch).
