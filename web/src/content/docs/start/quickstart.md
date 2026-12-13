---
title: Core Event Bus Quickstart
description: Run the low-level event bus in Rust, TypeScript, Python, or Go and understand adapters, asynchronous acceptance, backpressure, and shutdown.
---

# Core event bus quickstart

This page runs Net's low-level event bus in one process, then shows the
transport boundary for a real mesh. If you are building an application that needs
capability discovery and invocation, start with the SDK quickstart for your
language instead: [Rust](/docs/sdk/rust/quickstart),
[TypeScript](/docs/sdk/typescript/quickstart),
[Python](/docs/sdk/python/quickstart), or [Go](/docs/sdk/go/quickstart).

The bus is the Rust core crate's `EventBus`. Each binding wraps the same bus
behind its own entry point: `NetNode` in TypeScript and Python, `net.New` in Go.
The steps below are shown in each language that has them. Lifecycles and coverage
are not identical, and the text says where they differ.

Every Rust snippet below is compiled in CI as [`examples/docs_quickstart.rs`](https://github.com/ai-2070/net/blob/master/net/crates/net/examples/docs_quickstart.rs).

## First, which crate?

Net ships two Rust entry points. They are layers rather than alternatives:

|                   | `net-mesh` (this page)                                                  | `net-mesh-sdk` ([SDK quickstart](/docs/sdk/rust/quickstart))                           |
| ----------------- | ----------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| Imports as        | `net`                                                                   | `net_sdk`                                                                              |
| You get           | `EventBus` — shards, ring buffer, adapters, filters                     | `Net` (the bus, ergonomically) and `Mesh` (capabilities, nRPC, tools)                  |
| Reach for it when | you're embedding the bus, writing an adapter, or tuning the ingest path | you're building an agent, a service, or anything that discovers and calls capabilities |

Start with the SDK for capability discovery, typed invocation, daemons, and tool
calling. Use this page when embedding the bus, writing an adapter, or tuning the
ingest path.

The two share one runtime: `net_sdk::Net` _is_ an `EventBus` with a friendlier surface, and both crates pin to the same version.

TypeScript, Python, and Go have no such split to choose between. The bus entry
point ships in the same package as the rest of that language's SDK: `NetNode`
from `@net-mesh/sdk` (TypeScript) or `net_sdk` (Python), and `net.New` in the Go
module.

## Install

```sh
cargo add net-mesh tokio --features tokio/macros,tokio/rt-multi-thread
```

The crate name on crates.io is `net-mesh`; you import it as `net`. Default features compile the full stack — mesh transport, NAT traversal, CortEX, MeshDB, MeshOS, Dataforts. You can pare that down later if you want a smaller build.

That command is for Rust. The TypeScript, Python, and Go packages are installed
as described in [Install](/docs/start/install).

## Publish

```rust
use std::sync::atomic::Ordering;
use net::{Event, EventBus, EventBusConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bus = EventBus::new(EventBusConfig::default()).await?;

    bus.ingest(Event::from_str(r#"{"token": "hello", "index": 0}"#)?)?;
    bus.ingest(Event::from_str(r#"{"token": "world", "index": 1}"#)?)?;

    // Ingest is non-blocking; flush waits for the batch workers to drain.
    bus.flush().await?;

    let stats = bus.stats();
    println!(
        "ingested={} dispatched={} dropped={}",
        stats.events_ingested.load(Ordering::Relaxed),
        stats.events_dispatched.load(Ordering::Relaxed),
        stats.events_dropped.load(Ordering::Relaxed),
    );

    bus.shutdown().await?;
    Ok(())
}
```

```typescript
import { NetNode } from '@net-mesh/sdk';

const node = await NetNode.create();

node.emit({ token: 'hello', index: 0 });
node.emit({ token: 'world', index: 1 });

// emit is non-blocking; flush waits for the batch workers to drain.
await node.flush();

const stats = node.stats();
console.log(`ingested=${stats.eventsIngested} dropped=${stats.eventsDropped}`);

await node.shutdown();
```

```python
from net_sdk import NetNode

with NetNode() as node:
    node.emit({"token": "hello", "index": 0})
    node.emit({"token": "world", "index": 1})

    # emit is non-blocking; flush waits for the batch workers to drain.
    node.flush()

    stats = node.stats()
    print(f"ingested={stats.events_ingested} dropped={stats.events_dropped}")
# Leaving the with block calls node.shutdown().
```

```go
package main

import (
    "fmt"
    "log"

    net "github.com/ai-2070/net/go"
)

func main() {
    bus, err := net.New(nil) // nil = default config
    if err != nil {
        log.Fatal(err)
    }

    if err := bus.IngestRaw(`{"token": "hello", "index": 0}`); err != nil {
        log.Fatal(err)
    }
    if err := bus.IngestRaw(`{"token": "world", "index": 1}`); err != nil {
        log.Fatal(err)
    }

    // Ingest is non-blocking; Flush waits for the batch workers to drain.
    if err := bus.Flush(); err != nil {
        log.Fatal(err)
    }

    stats, err := bus.Stats()
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("ingested=%d dropped=%d\n", stats.EventsIngested, stats.EventsDropped)

    if err := bus.Shutdown(); err != nil {
        log.Fatal(err)
    }
}
```

Run the Rust program and you'll see `ingested=2 dispatched=2 dropped=0`. The
other three print `ingested=2 dropped=0`: their stats report events ingested and
events dropped, with no events-dispatched counter. That's the
whole ingest path: construct, ingest, flush, shutdown.

A few things worth knowing about what just happened:

- The default configuration (`EventBusConfig::default()` in Rust, no arguments to `NetNode`, `nil` to `net.New`) gives you a single-node bus backed by the **no-op adapter**, which accepts batches and discards them. It's the right shape for benchmarking the ingest path and the wrong shape for anything else.
- Ingest (`ingest` in Rust, `emit` in TypeScript and Python, `IngestRaw` or
  `Ingest` in Go) is non-blocking. It hashes the event onto a shard and returns; a
  background worker drains the shard into the adapter. Throughput depends on the
  adapter, payload, shard configuration, durability policy, build, and hardware.
- Because ingest is asynchronous, a receipt means _accepted into the local ring buffer_ — not _delivered_, and not _processed_. Under backpressure it can drop, which is why the dropped counter is worth printing. [Submitted Is Not Completed](/docs/guides/submitted-is-not-completed) is the long version of that distinction.
- Shutdown drains in-flight ingests, flushes everything to the adapter, and stops the workers cleanly. Calling it is the contract — dropping the bus without shutting down will lose anything still in the ring buffer. In Python the `with` block makes the call for you; in the other three you make it yourself.

## Reading events back

Poll is the cursor-based consumer, and it reads **through the adapter** rather than out of the local ring buffer:

```rust
use net::ConsumeRequest;

let response = bus.poll(ConsumeRequest::new(100)).await?;
for event in response.events {
    // `raw` is the payload as `Bytes` — the bus never assumes it's text.
    println!("{}", String::from_utf8_lossy(&event.raw));
}
```

```typescript
const response = await node.poll({ limit: 100 });
for (const event of response.events) {
  // `raw` is the payload decoded as UTF-8; `rawBytes` is the exact bytes.
  console.log(event.raw);
}
```

```python
response = node.poll(limit=100)
for event in response.events:
    # `raw` is the payload decoded as UTF-8.
    print(event.raw)
```

```go
response, err := bus.Poll(100, "") // limit, cursor
if err != nil {
    log.Fatal(err)
}
for _, raw := range response.Events {
    // Each event is its raw JSON payload, a json.RawMessage.
    fmt.Println(string(raw))
}
```

Run that against the configuration above and it returns **zero events** — the no-op adapter had nothing to hand back. That is not a bug you can configure away in one process: the core crate's readable adapters are Redis, JetStream, and the mesh itself, so reading your own events back means choosing one of them. The [mesh section below](#switch-to-the-mesh) is the usual answer; `--features redis` or `--features jetstream` are the others.

To resume, pass the previous response's next id (`next_id` in Rust and Python,
`nextId` in TypeScript, `NextID` in Go) back as the cursor: `from(...)` on the
Rust request, `cursor` in TypeScript and Python, the second argument of `Poll`
in Go. A filter narrows what comes back.

## Add a filter

Most consumers don't want every event on the bus. Filters are JSON predicates evaluated against the event payload:

```rust
use net::Filter;
use serde_json::json;

let request = ConsumeRequest::new(100)
    .filter(Filter::eq("token", json!("hello")));

let response = bus.poll(request).await?;
```

```typescript
const filter = JSON.stringify({ path: 'token', value: 'hello' });

const response = await node.poll({ limit: 100, filter });
```

```python
import json

token_filter = json.dumps({"path": "token", "value": "hello"})

response = node.poll(limit=100, filter=token_filter)
```

```go
response, err := bus.PollWith(net.PollOptions{
    Limit:  100,
    Filter: `{"path": "token", "value": "hello"}`,
})
if err != nil {
    log.Fatal(err)
}
```

In Rust, filter values are `serde_json::Value`, so `json!` is the shortest way to
write one. For several conditions at once, `FilterBuilder` accumulates them and
`build_and()` / `build_or()` combine them. TypeScript, Python, and Go have no
filter builder: they pass the filter as a JSON string in the grammar the
reference describes, and the bus parses it when you poll.

The filter DSL is equality on a dot-separated path, combined with `$and`, `$or`,
and `$not` — the full grammar lives in the [filter reference](/docs/reference/filter-dsl).

## Switch to the mesh

Everything above runs in one process. To turn the same code into a real distributed bus, you swap the adapter:

```rust
use net::adapter::net::{NetAdapterConfig, StaticKeypair};
use net::{AdapterConfig, EventBus, EventBusConfig};

// Both sides share a pre-shared key; the responder owns a static keypair
// and the initiator must already know its public half.
let psk = [0x42u8; 32];
let responder = StaticKeypair::generate();

let adapter = NetAdapterConfig::initiator(
    "0.0.0.0:7777".parse()?,   // bind
    "10.0.0.2:7777".parse()?,  // peer
    psk,
    responder.public,
);

let config = EventBusConfig::builder()
    .adapter(AdapterConfig::Net(Box::new(adapter)))
    .build()?;

let bus = EventBus::new(config).await?;
```

```typescript
import { generateNetKeypair } from '@net-mesh/core';
import { NetNode } from '@net-mesh/sdk';

// Both sides share a pre-shared key; the responder owns a static keypair
// and the initiator must already know its public half.
const psk = '42'.repeat(32); // 64 hex characters = 32 bytes
const responder = generateNetKeypair();

const node = await NetNode.create({
  transport: {
    type: 'mesh',
    bind: '0.0.0.0:7777',
    peer: '10.0.0.2:7777',
    psk,
    role: 'initiator',
    peerPublicKey: responder.publicKey,
  },
});
```

```python
from net import generate_net_keypair
from net_sdk import NetNode

# Both sides share a pre-shared key; the responder owns a static keypair
# and the initiator must already know its public half.
psk = "42" * 32  # 64 hex characters = 32 bytes
responder = generate_net_keypair()

node = NetNode(
    mesh_bind="0.0.0.0:7777",
    mesh_peer="10.0.0.2:7777",
    mesh_psk=psk,
    mesh_role="initiator",
    mesh_peer_public_key=responder.public_key,
)
```

```go
// Both sides share a pre-shared key; the responder owns a static keypair
// and the initiator must already know its public half.
// 64 hex characters = 32 bytes
psk := "4242424242424242424242424242424242424242424242424242424242424242"
responder, err := net.GenerateNetKeypair()
if err != nil {
    log.Fatal(err)
}

bus, err := net.New(&net.Config{
    Net: &net.NetConfig{
        BindAddr:      "0.0.0.0:7777",
        PeerAddr:      "10.0.0.2:7777",
        PSK:           psk,
        Role:          "initiator",
        PeerPublicKey: responder.PublicKey,
    },
})
if err != nil {
    log.Fatal(err)
}
```

Once configured, ingestion and consumption work identically — the same ingest call publishes onto the mesh, and the same poll call receives from it.

Rust takes the pre-shared key and the public key as 32-byte arrays. TypeScript,
Python, and Go take both as 64-character hex strings, and name the role with the
string `"initiator"` or `"responder"`. A responder is configured with its own
secret and public key instead of the peer's public key.

Two things this snippet makes explicit that are easy to skip past. A Net-adapter link is a **Noise session between two named peers**, so it is not symmetric: one side is the `initiator` and must already hold the other's static public key, the other is the `responder` and holds the keypair. And the key material is yours to distribute — the transport encrypts and authenticates every frame for you, but nothing here invents a PSK or discovers a peer on your behalf.

If what you actually want is a node that finds its peers by capability rather than by address, that's the mesh node surface in the SDK (`Mesh` in Rust, `MeshNode` in TypeScript and Python, `NewMeshNode` in Go), not the raw adapter — see the SDK quickstart for [Rust](/docs/sdk/rust/quickstart), [TypeScript](/docs/sdk/typescript/quickstart), [Python](/docs/sdk/python/quickstart), or [Go](/docs/sdk/go/quickstart).

That's the part that takes longer than five minutes to fully explore — channel naming, visibility scopes, durable persistence, capability-based authorization — but the call shape never changes. Once you have the loop above working locally, the rest is configuration.

## The agentic path

The event bus above is the substrate. Net's flagship use is agents discovering and
invoking work across the mesh — a different loop on the same foundation, and the
one the SDK is built for:

- [Rust SDK quickstart](/docs/sdk/rust/quickstart) — the same first program on the
  `net_sdk` surface, then a two-node `Mesh` that discovers capabilities. **Start
  here if you skipped the crate table above.** The same walk exists for
  [TypeScript](/docs/sdk/typescript/quickstart),
  [Python](/docs/sdk/python/quickstart), and [Go](/docs/sdk/go/quickstart).
- [Discover and Invoke](/docs/guides/discover-and-invoke) — query the mesh by
  capability (`net-mesh cap query --tag …`) and make a typed call.
- [Wrap an MCP Server](/docs/guides/wrap-mcp-server) — turn an existing MCP tool
  into a discoverable capability with one command.
- [Expose Net as MCP](/docs/guides/expose-net-as-mcp) — let any MCP host use the
  mesh.
- [The Agentic Mesh](/docs/worldview/agentic-mesh) — the worldview behind all of it.
