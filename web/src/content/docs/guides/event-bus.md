---
title: Using the Event Bus
description: "The event bus is the surface you'll spend most of your time at."
---
# Using the Event Bus

The event bus is the surface you'll spend most of your time at. This guide goes past the quickstart into the patterns you'll actually need in production: cursored consumption, filtered subscriptions, multi-shard polling, backpressure, and the lifecycle invariants that keep the bus from losing data.

The API is small. You'll mostly be composing four operations — construct, ingest, poll, shutdown — into the shape your workload needs.

> **A note on languages.** Every step below is shown in each binding that has
> it. The handle differs by language: Rust uses the core crate's `EventBus`,
> TypeScript and Python use the SDK's `NetNode`, and Go uses the `*net.Net`
> returned by `net.New`. Not every tuning knob crosses the binding boundary
> (batch sizing, shard-targeted polls and runtime scaling are the main gaps),
> and each section says so where a language is missing. Each language's SDK
> spine ([TypeScript](/docs/sdk/typescript/quickstart),
> [Python](/docs/sdk/python/quickstart), [Go](/docs/sdk/go/quickstart)) covers
> its own idioms in full.

## Constructing a bus

A bus is built from a config. In Rust that is an `EventBusConfig`; TypeScript takes an options object, Python takes keyword arguments, and Go takes a `Config` struct. The default config gives you a single-node, in-memory bus with sensible shard counts and batch settings. You'll replace pieces of it as your deployment grows.

```rust
use std::time::Duration;
use net::{EventBus, EventBusConfig, AdapterConfig, BatchConfig, BackpressureMode};
use net::adapter::net::NetAdapterConfig;

// The Net mesh adapter speaks the Net L0 transport. The initiator
// side needs the local bind address, the peer address, a shared
// pre-shared key, and the peer's static public key.
let net_adapter = NetAdapterConfig::initiator(
    "0.0.0.0:7777".parse()?,   // bind_addr
    "10.0.0.2:7777".parse()?,  // peer_addr
    psk,                        // [u8; 32] pre-shared key
    peer_static_pubkey,        // [u8; 32] responder static pubkey
);

let config = EventBusConfig::builder()
    .num_shards(16)
    .batch(BatchConfig {
        max_size: 1_024,
        max_delay: Duration::from_millis(5),
        ..BatchConfig::default()
    })
    .backpressure_mode(BackpressureMode::DropOldest)
    .adapter(AdapterConfig::Net(Box::new(net_adapter)))
    .build()?;

let bus = EventBus::new(config).await?;
```

```typescript
import { NetNode } from "@net-mesh/sdk";

// The mesh transport is the same initiator-side adapter. Keys are
// hex strings here, and `role` defaults to "initiator".
const node = await NetNode.create({
  shards: 16,
  backpressure: "drop_oldest",
  transport: {
    type: "mesh",
    bind: "0.0.0.0:7777",
    peer: "10.0.0.2:7777",
    psk,            // 64 hex chars (32 bytes)
    peerPublicKey,  // hex, the responder's static public key
  },
});
```

```python
from net_sdk import NetNode

# The mesh transport is the same initiator-side adapter. Keys are
# hex strings here, and `mesh_role` is required.
node = NetNode(
    shards=16,
    backpressure="drop_oldest",
    mesh_bind="0.0.0.0:7777",
    mesh_peer="10.0.0.2:7777",
    mesh_psk=psk,                          # 64 hex chars (32 bytes)
    mesh_role="initiator",
    mesh_peer_public_key=peer_public_key,  # hex, responder's static key
)
```

```go
import net "github.com/ai-2070/net/go"

// The Net field selects the same initiator-side mesh adapter.
// Keys are hex strings here.
bus, err := net.New(&net.Config{
    NumShards:        16,
    BackpressureMode: "DropOldest",
    Net: &net.NetConfig{
        BindAddr:      "0.0.0.0:7777",
        PeerAddr:      "10.0.0.2:7777",
        PSK:           psk,           // 64 hex chars (32 bytes)
        Role:          "initiator",
        PeerPublicKey: peerPublicKey, // hex, responder's static key
    },
})
```

Only Rust sets the batch config. The TypeScript, Python and Go constructors take the shard count, the ring buffer capacity, the backpressure mode and the transport, and run with the default batch settings.

A few of the knobs are worth understanding:

**Shards.** Ingestion is parallelized across `num_shards` independent ring buffers. Each ingest call hashes the event onto a shard and pushes lock-free; one batch worker per shard drains into the adapter. More shards mean less contention under heavy load but more memory and more workers. The default tracks your physical core count, which is a reasonable compromise; bump it if you're seeing contention metrics climb under sustained ingest.

**Batch.** A batch worker pulls events off its shard and dispatches them to the adapter in batches. `max_size` is the ceiling on a batch and `min_size` the floor; `max_delay` caps how long the worker waits to fill one before flushing. With `adaptive` on (the default), the worker sizes each batch between those bounds based on recent ingestion velocity. The trade-off is straightforward — bigger batches amortize the adapter call, smaller batches reduce tail latency. `BatchConfig::high_throughput()` and `BatchConfig::low_latency()` ship as presets for the two ends of that trade-off.

**Backpressure.** When a shard's ring buffer fills, the backpressure mode decides what happens to new ingests. `DropOldest` (the default) evicts the oldest event in the buffer and accepts the new one. `DropNewest` and `FailProducer` both refuse the incoming event and return a backpressure error from the ingest call; they differ in intent, not in what the producer sees. The raw-buffer paths report the refusal in their return value and never throw: TypeScript's `emitBuffer` returns `false`, so check it. `Sample { rate }` also refuses the incoming event on a full buffer, with its own `Sampled` error. So `DropOldest` is the only mode that loses data without telling the producer, and `events_dropped` does not tell you either: it counts refusals, and an eviction is not one. Evictions are counted in `events_evicted`. Pick based on whether your data is more valuable at the head or the tail of the stream. TypeScript and Python spell the first three modes `"drop_oldest"`, `"drop_newest"` and `"fail_producer"`, and Go spells them `"DropOldest"`, `"DropNewest"` and `"FailProducer"`. `Sample` is Rust-only.

**Adapter.** Where events actually go. `NoopAdapter` is the default (in-memory, no persistence). `NetAdapter` is the mesh transport. `RedisAdapter` and `JetStreamAdapter` are available behind feature flags for shops that want to bridge to an existing broker during a transition. TypeScript selects one with the `transport` option (`memory`, `redis`, `jetstream`, `mesh`) and Python with the `redis_*`, `jetstream_*` and `mesh_*` keyword arguments. Go's `Config` has the mesh adapter only: leave `Net` nil for the in-memory default.

## Ingestion

Ingestion is non-blocking: `bus.ingest()` in Rust, `emit` in TypeScript and Python, `Ingest` in Go. It hashes the event onto a shard, pushes onto the ring buffer, and returns. In Rust the hot path doesn't allocate, doesn't take a lock, and doesn't make a system call. The other bindings first serialize the event (to JSON, unless you hand over a raw JSON string or buffer) and copy it across their native boundary, synchronously, on the calling thread; the enqueue that follows is the same non-blocking ring-buffer push.

```rust
let event = Event::from_str(r#"{"token": "hello", "index": 0}"#)?;
bus.ingest(event)?;
```

```typescript
node.emit({ token: "hello", index: 0 });
```

```python
node.emit({"token": "hello", "index": 0})
```

```go
err := bus.Ingest(map[string]any{"token": "hello", "index": 0})
```

In TypeScript `emit` is synchronous and throws when the event is not accepted. In Python it raises. Both return a receipt with the shard id and timestamp. Go returns only an `error`.

For the highest-throughput case — pre-serialized bytes from a network buffer or a file — use the raw form to skip the JSON parse. Rust and TypeScript take the bytes themselves; Python and Go take the serialized JSON as a string:

```rust
use net::RawEvent;

let raw = RawEvent::from_bytes(network_buffer);
bus.ingest_raw(raw)?;
```

```typescript
// Takes a Buffer. Returns false, rather than throwing, on failure.
const accepted = node.emitBuffer(networkBuffer);
```

```python
node.emit_raw(json_line)
```

```go
err := bus.IngestRaw(jsonLine)
```

Either form is safe to call from many threads concurrently. The shard hashing keeps producers from contending on the same buffer.

### The SDK's five ingest methods

In Rust, `net_sdk::Net` wraps the above in a family that trades ergonomics
against speed. Pick by what you already have in hand:

| Method | Takes | Speed | Returns |
|---|---|---|---|
| `emit(&T)` | Anything `Serialize` | Fast | `Receipt` |
| `emit_str(json)` | `&str` | Fast | `Receipt` |
| `emit_raw(bytes)` | `impl Into<Bytes>` | Fastest | `Receipt` |
| `emit_batch(&[T])` | Slice of `Serialize` | Bulk | `usize` accepted |
| `emit_raw_batch(Vec<Bytes>)` | Raw byte vecs | Bulk, fastest | `usize` accepted |

The single-event forms return a `Receipt` (`shard_id`, `timestamp`) confirming
acceptance into the ring buffer. The batch forms return **a count**, not
receipts — so `accepted < len` means some were dropped and you won't know
which. If that matters, emit singly or track it yourself.

`emit_raw` is fastest because it skips both the JSON parse and the hash
computation — reach for it when the bytes came off a socket or a file and you
have no reason to look inside them.

The other bindings expose the same family under their own names:

| | Single | Single, raw | Batch | Batch, raw |
|---|---|---|---|---|
| TypeScript | `emit` | `emitRaw` (string), `emitBuffer` | `emitBatch` | `emitRawBatch` |
| Python | `emit` | `emit_raw` (string) | `emit_batch` | `emit_raw_batch` |
| Go | `Ingest` | `IngestRaw` (string) | `IngestBatch` | `IngestRawBatch` |

The batch forms return a count in every language. Go's `IngestBatch` skips a
value that fails to marshal and still ingests the rest, so its count can be
short for two different reasons; `IngestBatchChecked` returns an error for the
marshal failure instead.

## Consumption

Polling is the cursor-based consumer. You describe what you want (limit, optional cursor, optional filter, optional shard set), and the bus merges results across shards in causal order. Rust builds a `ConsumeRequest` for `bus.poll()`, TypeScript and Python pass the same fields to `node.poll`, and Go passes a `PollOptions` to `PollWith`. Outside Rust the filter travels as a JSON string.

```rust
use net::{ConsumeRequest, Filter};
use serde_json::json;

let request = ConsumeRequest::new(100)
    .filter(Filter::eq("token", json!("hello")));

let response = bus.poll(request).await?;
for event in &response.events {
    process(event);
}

// Resume from where we left off
if let Some(cursor) = response.next_id {
    let next = ConsumeRequest::new(100).from(cursor);
    let next_response = bus.poll(next).await?;
    /* ... */
}
```

```typescript
const response = await node.poll({
  limit: 100,
  filter: JSON.stringify({ path: "token", value: "hello" }),
});
for (const event of response.events) {
  handle(event);
}

// Resume from where we left off
if (response.nextId !== undefined) {
  const next = await node.poll({ limit: 100, cursor: response.nextId });
  /* ... */
}
```

```python
import json

response = node.poll(
    limit=100,
    filter=json.dumps({"path": "token", "value": "hello"}),
)
for event in response.events:
    process(event)

# Resume from where we left off
if response.next_id is not None:
    next_response = node.poll(limit=100, cursor=response.next_id)
    ...
```

```go
resp, err := bus.PollWith(net.PollOptions{
    Limit:  100,
    Filter: `{"path":"token","value":"hello"}`,
})
if err != nil {
    log.Fatal(err)
}
for _, event := range resp.Events {
    process(event)
}

// Resume from where we left off
if resp.NextID != "" {
    next, err := bus.Poll(100, resp.NextID)
    /* ... */
}
```

The cursor (`next_id` in Rust and Python, `nextId` in TypeScript, `NextID` in Go) is opaque — it encodes each shard's stream position as a base64-encoded JSON map, and it's the only thing you need to persist for at-least-once resumption. Hand it back unchanged on the next request (`.from(...)` in Rust, the `cursor` field or argument elsewhere) and the bus picks up from exactly where the previous response ended. It's absent only when the poll made no progress at all (`None` in Rust and Python, `undefined` in TypeScript, an empty string in Go), so a resumption loop simply carries the last cursor it was given forward.

If you don't pass a cursor, the bus starts from the beginning of each shard's stream. If the events your cursor points past have already been trimmed by the adapter (Redis `max_stream_len`, JetStream `max_messages` / `max_age`), the next poll resumes from the earliest event still retained — there's no separate gap signal, but the `has_more`, `failed_shards`, and `stalled_shards` fields on the Rust response surface the adapter-health conditions you'll want to alert on. The TypeScript, Python and Go responses carry `has_more` (`hasMore`, `HasMore`) but not the two shard lists.

## Filtering

Filters are JSON-path equality predicates evaluated against the event payload after retrieval from the adapter, composable through the boolean operators `$and`, `$or`, and `$not`. Rust has a typed `Filter` builder. The other bindings pass the filter's JSON form directly:

```rust
use net::Filter;
use serde_json::json;

let filter = Filter::and(vec![
    Filter::eq("level", json!("error")),
    Filter::eq("service", json!("api")),
]);

let request = ConsumeRequest::new(100).filter(filter);
```

```typescript
const filter = JSON.stringify({
  $and: [
    { path: "level", value: "error" },
    { path: "service", value: "api" },
  ],
});

const request = { limit: 100, filter };
```

```python
import json

error_filter = json.dumps({
    "$and": [
        {"path": "level", "value": "error"},
        {"path": "service", "value": "api"},
    ],
})

request = {"limit": 100, "filter": error_filter}  # node.poll(**request)
```

```go
filter := `{"$and":[
    {"path":"level","value":"error"},
    {"path":"service","value":"api"}
]}`

request := net.PollOptions{Limit: 100, Filter: filter}
```

The path syntax is dot-separated (`"error.stack.0"`) and supports numeric segments for array indexing. The value side of an equality is any JSON value — strings, numbers, booleans, nested objects — and is compared by structural equality.

Filters serialize as JSON, so the same filter can travel as a subscription parameter or as an nRPC `net-where` header, and a filter built in one language reads the same in another. In Go the filter string must be a JSON object; `PollWith` rejects anything else before the call. For the exact grammar, see [filter-dsl reference](/docs/reference/filter-dsl).

## Targeting specific shards

By default, a poll merges results across every shard. For specialized workloads — sharded daemons, partitioned consumers — you can restrict the poll to a specific subset:

```rust
let request = ConsumeRequest::new(100)
    .shards(vec![0, 2, 4, 6]);

let response = bus.poll(request).await?;
```

```go
resp, err := bus.PollWith(net.PollOptions{
    Limit:  100,
    Shards: []uint16{0, 2, 4, 6},
})
```

The TypeScript and Python `poll` has no shard option; it always merges across every shard.

This is mostly useful when you've partitioned consumers by shard (the hash that puts an event on shard `N` will keep putting events from the same key on shard `N`), so a partition-N consumer can poll only its own slice without paying for the cross-shard merge.

## Lifecycle

The bus has an explicit shutdown protocol that has to be called for clean termination:

```rust
bus.shutdown().await?;
```

```typescript
await node.shutdown();
```

```python
node.shutdown()
```

```go
err := bus.Shutdown()
```

What this does, in order: stops accepting new ingests, waits for in-flight ingests to finish, signals each shard's drain worker to flush, waits for batch workers to dispatch the final batches to the adapter, and tears down the workers.

If you drop the bus without calling `shutdown()` — or if a panic short-circuits your shutdown path — events still in the ring buffers are lost. In Rust the bus's `Drop` impl logs a warning when this happens, and the `EventBusStats` flags the shutdown as lossy so monitoring can pick it up. Treat the warning as a bug to fix, not a routine event.

The same rule holds in the other bindings. A Python `NetNode` is a context manager, and leaving a `with NetNode(...) as node:` block calls `shutdown()` for you. Go attaches a finalizer that calls `Shutdown`, but the runtime does not promise to run finalizers before the process exits, so call it yourself, usually with `defer`. TypeScript has neither: `await node.shutdown()` is the only drain.

## Watching the bus

`bus.stats()` returns a snapshot of the bus's counters: events ingested, events dropped (refused under backpressure), events evicted (accepted, then given up for newer ones under `DropOldest`), batches dispatched, events dispatched, and events lost after they were accepted. Hook this into your metrics pipeline and you'll see hot spots before they become outages:

```rust
let stats = bus.stats();
println!("ingested: {}, dropped: {}, evicted: {}, dispatched: {}",
    stats.events_ingested.load(Ordering::Relaxed),
    stats.events_dropped.load(Ordering::Relaxed),
    stats.events_evicted.load(Ordering::Relaxed),
    stats.events_dispatched.load(Ordering::Relaxed));
```

```typescript
const stats = node.stats();
console.log(`ingested: ${stats.eventsIngested}`);
console.log(`dropped: ${stats.eventsDropped}, evicted: ${stats.eventsEvicted}`);
```

```python
stats = node.stats()
print(f"ingested: {stats.events_ingested}")
print(f"dropped: {stats.events_dropped}, evicted: {stats.events_evicted}")
```

```go
stats, err := bus.Stats()
if err != nil {
    log.Fatal(err)
}
fmt.Printf("ingested: %d, dropped: %d, evicted: %d\n",
    stats.EventsIngested, stats.EventsDropped, stats.EventsEvicted)
```

In Rust the counters are atomic and lock-free; reading them is free. The other bindings return a plain copy of a subset: events ingested, dropped and evicted, and batches dispatched. None of them carries the events-dispatched counter. The TypeScript values are `bigint`. Go's `Stats()` crosses the cgo boundary, so it returns an `error` as well and fails once the bus is shut down.

## Scaling shards on the fly

A bus can add and remove shards at runtime whenever it was built with a `ScalingPolicy` (the default). Under the hood the mapper's `evaluate_scaling()` watches per-shard utilization and returns a `ScalingDecision` — `None`, `ScaleUp(n)`, or `ScaleDown(n)`. You can either let the built-in monitor act on those decisions for you, or drive scaling yourself:

```rust
use std::sync::Arc;

let bus = Arc::new(EventBus::new(config).await?);

// Option 1: let the built-in monitor watch utilization and
// apply ScaleUp / ScaleDown within the policy's bounds.
bus.start_scaling_monitor();

// Option 2: drive it yourself. Both take a count and return the
// affected shard ids.
let added = bus.manual_scale_up(2).await?;     // Vec<u16> of new shard ids
let removed = bus.manual_scale_down(1).await?; // Vec<u16> of drained ids
```

Runtime scaling is a Rust API. The TypeScript, Python and Go bindings fix the shard count at construction and expose no call to start the monitor or to scale by hand.

Adding shards is cheap — new ring buffers, new workers, and the next ingest with a hash that lands on them will be served immediately. Removing shards is more involved: the bus marks each shard draining, waits for its drain worker to clear the buffer and dispatch the final batch, and only then unregisters it (`manual_scale_down` returns the ids that fully drained). The merger's view is updated atomically so a poll can't be routed to a half-removed shard.

## Common shapes

Three patterns cover most of what you'll write:

**Producer-only**, where the bus is purely an ingestion endpoint. Construct with a durable adapter (`NetAdapter` against a mesh that has RedEX enabled, or `RedisAdapter`); ingest from your application; let consumers elsewhere on the mesh poll independently.

**Consumer-only**, where the bus exists only to drive a downstream component. Construct with the same adapter, never ingest, and run a polling loop until shutdown.

**Both**, where a single bus instance both ingests and consumes — typical for daemons that read events, transform them, and emit derived events. Most application code lives here.

The single primitive shapes all three. The bus doesn't care which role you're playing.

## The same loop, four ways

Construct, ingest, flush, read, shut down — in each binding's own idiom. The
call shapes match; the ergonomics don't, and pretending otherwise is how people
get stuck.

**The Rust, TypeScript and Python versions below configure Redis, and that is
not incidental.** The default (memory) selects the Noop adapter, which counts
batches and discards them — its `poll_shard` always returns empty. Ingestion
succeeds and the read step then yields nothing. Memory is for construction,
ingestion, batching, backpressure, counters and lifecycle; reach for Redis,
JetStream or a mesh pair as soon as something has to come back out.

```rust
use net::{
    AdapterConfig, ConsumeRequest, Event, EventBus, EventBusConfig, RedisAdapterConfig,
};

let mut config = EventBusConfig::default();
config.adapter = AdapterConfig::Redis(RedisAdapterConfig::new("redis://127.0.0.1:6379"));

let bus = EventBus::new(config).await?;
bus.ingest(Event::from_str(r#"{"sensor": "lidar"}"#)?)?;
bus.flush().await?;

let response = bus.poll(ConsumeRequest::new(100)).await?;
bus.shutdown().await?;
```

```typescript
import { NetNode } from "@net-mesh/sdk";

const node = await NetNode.create({
  shards: 4,
  transport: { type: "redis", url: "redis://127.0.0.1:6379" },
});
node.emit({ sensor: "lidar" });
await node.flush();

const response = await node.poll({ limit: 100 });
await node.shutdown();
```

```python
from net_sdk import NetNode

# Leaving the `with` block shuts the node down.
with NetNode(shards=4, redis_url="redis://127.0.0.1:6379") as node:
    node.emit({"sensor": "lidar"})
    node.flush()

    response = node.poll(limit=100)
```

```go
bus, err := net.New(nil) // memory: Config has no Redis or JetStream field
if err != nil {
    log.Fatal(err)
}
defer bus.Shutdown()

if err := bus.Ingest(map[string]any{"sensor": "lidar"}); err != nil {
    log.Fatal(err)
}
if err := bus.Flush(); err != nil {
    log.Fatal(err)
}

resp, err := bus.Poll(100, "") // "" = from the earliest buffered event
if err != nil {
    log.Fatal(err)
}
```

The Go version runs on the memory default because the Go `Config` exposes no
Redis or JetStream transport, so its `Poll` returns zero events. A Go bus reads
events back only over the mesh adapter (`Config.Net`), where they come from the
peer.

TypeScript's `emit` is synchronous and everything else awaits; shutdown is
explicit because Node finalizers are not deterministic. In Python the context
manager owns the drain, so there's no shutdown call to forget.

Rust, TypeScript and Python can also read as a stream instead of paging by
hand. The stream polls for you with adaptive backoff and carries the cursor
forward. In Rust it lives on the SDK's `net_sdk::Net` handle, not on the core
`EventBus`:

```rust
use futures::StreamExt;
use net_sdk::SubscribeOpts;

// `node` is a `net_sdk::Net`.
let mut stream = node.subscribe(SubscribeOpts::default().limit(100));
while let Some(event) = stream.next().await {
    println!("{}", event?.raw_str().unwrap_or("<non-utf8>"));
}
```

```typescript
for await (const event of node.subscribe({ limit: 100 })) {
  console.log(event.raw);
}
```

```python
for event in node.subscribe(limit=100, timeout=5.0):
    print(event.raw)
```

Two differences are worth internalizing rather than discovering. Go has **no
subscribe iterator** — you page with `Poll(limit, cursor)` and carry `NextID`
forward yourself. And Python's `subscribe` takes a `timeout`, so a consumer that
never sees another event returns rather than blocking forever. The Rust and
TypeScript streams have no timeout, so on a memory node they wait forever.

Everything above the bus — capabilities, nRPC, folds — has the same
four-language parity. What varies is which knobs are surfaced: batch sizing
and runtime scaling stay in Rust, shard-targeted polls reach only Rust and Go,
and the bindings expose the subset that makes sense as constructor arguments.
