---
title: Mesh Streams and Backpressure
description: Direct peer-to-peer streams outside the event bus, and the three canonical ways a daemon can respond when the window fills.
---

# Mesh Streams and Backpressure

The event bus fans events out to whoever is subscribed. Sometimes you want the
opposite: a direct, typed stream to **one specific peer**, with an explicit
reliability mode and a bounded in-flight window. That's a mesh stream.

This page's "mesh streams" are credit-bounded, point-to-point bytes on a live
session (`open_stream` in Rust and Python, `openStream` in TypeScript,
`OpenStream` in Go) — one flow to one peer, with a byte window before
backpressure. They are **not** request/response streaming; for the four typed call
shapes (unary, server-streaming, client-streaming, duplex) see
[Typed RPC with nRPC](/docs/guides/nrpc) and
[Protected streaming](/docs/guides/protected-streaming).

## Opening one

```rust
use net_sdk::{MeshBuilder, Reliability, StreamConfig};

let node = MeshBuilder::new("127.0.0.1:9000", &[0x42u8; 32])?.build().await?;
// ... handshake with a peer ...

let stream = node.open_stream(
    peer_node_id,
    0x42,                                    // stream id
    StreamConfig::new()
        .with_reliability(Reliability::Reliable)
        .with_window_bytes(256),             // in-flight cap before backpressure
)?;
```

```typescript
import { MeshNode } from '@net-mesh/sdk';

const node = await MeshNode.create({
  bindAddr: '127.0.0.1:9000',
  psk: '42'.repeat(32),
});
// ... handshake with a peer ...

const stream = node.openStream(peerNodeId, {
  streamId: 0x42n,
  reliability: 'reliable',
  windowBytes: 256, // in-flight cap before backpressure
});
```

```python
from net_sdk import MeshNode

node = MeshNode("127.0.0.1:9000", "42" * 32)
# ... handshake with a peer ...

stream = node.open_stream(
    peer_node_id,
    0x42,                    # stream id
    reliability="reliable",
    window_bytes=256,        # in-flight cap before backpressure
)
```

```go
import (
    "strings"

    net "github.com/ai-2070/net/go"
)

node, err := net.NewMeshNode(net.MeshConfig{
    BindAddr: "127.0.0.1:9000",
    PskHex:   strings.Repeat("42", 32),
})
// ... handshake with a peer ...

stream, err := node.OpenStream(peerNodeID, 0x42, net.StreamConfig{
    Reliability: "reliable",
    WindowBytes: net.WindowBytesOf(256), // in-flight cap before backpressure
})
```

Every binding has the same two reliability modes, reliable and fire-and-forget,
and fire-and-forget is the default. Rust names them with the `Reliability` enum;
TypeScript, Python and Go take the strings `"reliable"` and `"fire_and_forget"`.
Leaving the window unset gives the 64 KiB default, and a window of `0` turns
backpressure off for that stream. In Go the window is a pointer so that unset and
zero stay distinct: use `net.WindowBytesOf(n)` or `net.UnboundedWindow()`.

The window is the whole mechanism. Once that much data is in flight and
unacknowledged, sends fail with a backpressure error until the peer catches up.

On a fire-and-forget stream, what gets lost does not count against the window
for longer than about a round trip. An overloaded link is the exception: there it
counts for up to a few seconds, so the stream slows down and leaves room for
others.

## Backpressure is a signal, not a policy

**The transport never retries or buffers on your behalf.** When the window is
full it tells you, immediately, and the decision is yours. That's deliberate —
a transport that silently buffered would turn a visible backpressure event into
invisible memory growth and unbounded latency.

Which means every stream producer has to pick one of three behaviours.

### 1. Drop — for telemetry and sampled streams

The right answer when a newer reading supersedes an older one.

```rust
match node.send_on_stream(&stream, &[payload]).await {
    Ok(()) => {}
    Err(SdkError::Backpressure) => metrics::inc("stream.backpressure_drops"),
    Err(SdkError::NotConnected) => { /* peer gone or stream closed */ }
    Err(e) => tracing::warn!(error = %e, "transport error"),
}
```

```typescript
try {
  await node.sendOnStream(stream, [payload]);
} catch (e) {
  if (e instanceof BackpressureError) {
    backpressureDrops += 1;
  } else if (e instanceof NotConnectedError) {
    // peer gone or stream closed
  } else {
    console.warn('transport error', e);
  }
}
```

```python
try:
    node.send_on_stream(stream, [payload])
except BackpressureError:
    backpressure_drops += 1
except NotConnectedError:
    pass  # peer gone or stream closed
except Exception as e:
    log.warning("transport error: %s", e)
```

```go
err := stream.Send([][]byte{payload})
switch {
case err == nil:
case errors.Is(err, net.ErrBackpressure):
    backpressureDrops++
case errors.Is(err, net.ErrNotConnected):
    // peer gone or stream closed
default:
    log.Printf("transport error: %v", err)
}
```

In Rust, TypeScript and Python the send methods hang off the node and take the
stream handle. In Go they are methods on the stream itself. `BackpressureError`
and `NotConnectedError` are exported by `@net-mesh/sdk` and by `net_sdk`; Go
returns the sentinels `net.ErrBackpressure` and `net.ErrNotConnected`. The
Python send calls are synchronous and block the calling thread.

> In Rust, `SdkError` is `#[non_exhaustive]`. Always include a wildcard arm — new
> variants are a minor-version change, and a closed match would stop compiling.
> Match the variants whose remediation differs; let the rest fall through.

### 2. Retry with backoff — for events that matter

```rust
node.send_with_retry(&stream, &[payload], 8).await?;   // up to 8 retries
```

```typescript
await node.sendWithRetry(stream, [payload], 8); // up to 8 retries
```

```python
node.send_with_retry(stream, [payload], 8)  # up to 8 retries
```

```go
err := stream.SendWithRetry([][]byte{payload}, 8) // up to 8 retries
```

The retry count is the number of retries after the first attempt. The delay
between attempts starts at 5 ms and doubles up to 200 ms. Only backpressure is
retried: a transport error or a lost peer is returned at once, and if the stream
is still saturated after the last retry the call fails with the backpressure
error. TypeScript and Python default the count to 8 when it is omitted.

### 3. Block until the network lets up

```rust
node.send_blocking(&stream, &[payload]).await?;
```

```typescript
await node.sendBlocking(stream, [payload]);
```

```python
node.send_blocking(stream, [payload])
```

```go
err := stream.SendBlocking([][]byte{payload})
```

Bounded, but generously: the worst case is roughly 13 minutes. Use it when
losing the event is worse than stalling the producer, and make sure stalling
the producer is actually acceptable — this is the option that turns a network
problem into an application-wide one if you pick it by default.

## Watching the window

```rust
let stats = node.stream_stats(peer_node_id, 0x42);   // None if closed/never opened
```

```typescript
const stats = node.streamStats(peerNodeId, 0x42n); // null if closed/never opened
```

```python
stats = node.stream_stats(peer_node_id, 0x42)  # None if closed/never opened
```

```go
stats, err := node.StreamStats(peerNodeID, 0x42) // nil if closed/never opened
```

`StreamStats` carries per-stream tx/rx sequence numbers, the send credit still
available, the window size, and a cumulative count of backpressure rejections
(`backpressure_events` in Rust and Python, `backpressureEvents` in TypeScript,
`BackpressureEvents` in Go). That counter is the one to alert on: a stream that
is constantly backpressured is a stream whose producer is outrunning its consumer, and no retry policy
fixes that.

## Other bindings

The same three patterns exist in every SDK, as the examples above show. In every
one, backpressure surfaces as a typed error you branch on:
[Rust](/docs/sdk/rust/errors), [TypeScript](/docs/sdk/typescript/errors),
[Python](/docs/sdk/python/errors), [Go](/docs/sdk/go/errors).

## See also

- [Using the Event Bus](/docs/guides/event-bus) — the fan-out alternative
- [Submitted Is Not Completed](/docs/guides/submitted-is-not-completed)
- [Error Codes](/docs/reference/error-codes)
