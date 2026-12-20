---
title: Running in Production
description: The defaults are tuned for tests and benchmarks, not for production.
---
# Running Net in Production

The defaults are tuned for tests and benchmarks, not for production. This guide
is the list of decisions you have to make before a deployment is real, and the
consequence of getting each one wrong. The decisions are the same in every
language; where a binding spells a knob differently, or does not have it, the
section says so.

## The defaults you must change

**The adapter.** The default bus uses the no-op adapter, which accepts batches
and discards them. Nothing persists, and `poll()` returns nothing. That default
is `EventBusConfig::default()` in Rust, a TypeScript `NetNode` created without a
`transport` (or with `{ type: "memory" }`), a Python `NetNode` given no
`redis_*`, `jetstream_*` or `mesh_*` arguments, and a Go `Config` whose `Net`
field is nil. Choose the mesh, Redis, or JetStream deliberately (Go's `Config`
offers the mesh only). This is the single most common production surprise — see
[Troubleshooting](/docs/guides/troubleshooting).

**Key material.** The Net adapter needs a PSK you generate and distribute, plus
a static keypair on the responder side whose public half the initiator already
holds. The library does not provision these keys, distribute them, rotate them,
or notice a leak. Treat the PSK as a mesh-membership secret. See
[Security model](/docs/concepts/security-model).

**Feature flags.** In Rust you choose what gets compiled. The default set is
broad (`net`, `nat-traversal`, `cortex`, `meshdb`, `meshos`, `dataforts`). Pare
it down for smaller builds, but know which choices are behavioural rather than
cosmetic: `regex` fails closed when absent, and `port-mapping` is off because it
modifies router state. The TypeScript, Python and Go packages ship a fixed
feature set, and none of them enables `regex`. See
[Install](/docs/start/install/rust#feature-flags).

## Capacity knobs that matter

**Shards** parallelize ingest across independent ring buffers. The knob is
`num_shards` in Rust, `shards` in TypeScript and Python, and `NumShards` in Go.
The default is the number of logical cores available to the process (Rust's
`std::thread::available_parallelism`), not the physical core count.
Raise it if contention metrics climb under sustained ingest; each shard costs
memory and a worker.

**Batching** (`BatchConfig`) trades throughput against tail latency. Bigger
batches amortize the adapter call; smaller ones cut latency.
`BatchConfig::high_throughput()` and `low_latency()` are the two presets. Batch
settings are a Rust knob: the TypeScript, Python and Go constructors run with
the default batch config.

**Backpressure** decides what happens when a ring buffer fills. Only the default
mode loses data without telling the producer:

| Mode | On a full buffer | Producer learns? |
| --- | --- | --- |
| `DropOldest` (default) | evicts the oldest buffered event, accepts the new one | no |
| `DropNewest` | refuses the incoming event | **yes** |
| `Sample { rate }` | refuses the incoming event | **yes** |
| `FailProducer` | refuses the incoming event | **yes** |

When a mode refuses an event, the single-event ingest fails: Rust returns an
`Err`, TypeScript's `emit` throws, Python's `emit` raises, and Go's `Ingest`
returns an error. The batch forms return a short count instead. Today
`DropNewest` and `FailProducer` behave identically at the call. `Sample` does
not sample yet: it refuses on a full buffer with a `Sampled` error rather than
keeping one event in `rate`. TypeScript and Python spell the modes
`"drop_oldest"`, `"drop_newest"` and `"fail_producer"`, Go spells them
`"DropOldest"`, `"DropNewest"` and `"FailProducer"`, and `Sample` is Rust-only.

Pick based on whether your data is more valuable at the head or the tail of the
stream — and whether losing it silently is acceptable. If it isn't, move off
`DropOldest` and handle the refusal at the call site; monitoring
`events_evicted` after the fact is not the same thing.

## Shutdown is a contract, not a nicety

Shutdown stops new ingests, waits for in-flight ones, flushes each shard, waits
for batch workers to dispatch, and tears down. It is `shutdown().await` in Rust,
`await node.shutdown()` in TypeScript, `node.shutdown()` in Python (leaving a
`with NetNode(...)` block calls it for you), and `Shutdown()` in Go. **Drop the
bus without it and buffered events are lost.**

Wire it into your process's termination path, including the panic path. In
Rust a lossy shutdown is detectable. A bus dropped without shutdown logs a
warning through `tracing`. A shutdown that has to give up on in-flight producers
sets `EventBusStats::shutdown_was_lossy`, which you can read after
`shutdown_via_ref()`, the form that leaves the bus in place. Assert on that flag
in integration tests rather than discovering it in production. The other
bindings expose neither signal.

## What to monitor

The bus's `stats()` counters are cheap to read. In Rust they are atomic and
lock-free. At minimum:

- **`events_evicted`** — the loss under `DropOldest`, the default mode: events
  accepted and then given up for newer ones. Nothing else reports it. It is
  `eventsEvicted` in TypeScript and `EventsEvicted` in Go.
- **`events_dropped`** — events refused in the other modes, where the producer
  was told. It is `eventsDropped` in TypeScript and `EventsDropped` in Go. Any
  sustained non-zero value of either means you're losing data.
- **`events_ingested` vs `events_dispatched`** — a widening gap means the
  adapter isn't keeping up. Only Rust carries `events_dispatched`.
- **`shutdown_was_lossy`** — should never be true. Rust only.

On the consume side, the Rust `ConsumeResponse` carries `has_more`,
`failed_shards`, and `stalled_shards`. `failed_shards` and `stalled_shards` are
adapter-health conditions and belong on an alert. The TypeScript, Python and Go
poll responses carry `has_more` (`hasMore`, `HasMore`) but not the two shard
lists.

[Deck](/docs/reference/deck) gives you the live cluster view — node health,
daemon supervision, migrations, an nRPC tail, and a failures tab.

## Scaling shards at runtime

A bus built with a `ScalingPolicy` (the default) can add and remove shards
while running:

```rust
// `bus` is an Arc<EventBus>: the monitor keeps a weak reference to it.
bus.start_scaling_monitor();                   // automatic, within policy bounds
let added = bus.manual_scale_up(2).await?;     // or drive it yourself
let removed = bus.manual_scale_down(1).await?;
```

Runtime scaling is a Rust API. The TypeScript, Python and Go bindings fix the
shard count at construction and expose no call to start the monitor or to scale
by hand.

Adding is cheap. Removing is not instantaneous: the bus marks the shard
draining, waits for its worker to clear the buffer and dispatch, then
unregisters it — `manual_scale_down` returns only the ids that fully drained.

Note the mid-poll caveat: a scaling change that lands during a `poll()` is
invisible to that call and appears on the next one. Pagination via `next_id`
makes this self-healing, but if you need topology-stable semantics you must
serialize polls against scaling yourself.

## Data retention is the adapter's business

If your cursor points past events the adapter has trimmed, the next poll
resumes from the earliest event still retained. The trimming limits are Redis
`max_stream_len` and JetStream `max_messages` / `max_age` in Rust,
`maxStreamLen`, `maxMessages` and `maxAgeMs` in TypeScript, and
`redis_max_stream_len`, `jetstream_max_messages` and `jetstream_max_age_ms` in
Python. **There is no separate gap signal** — you will not get an error telling
you that you missed events. If detecting gaps matters, track sequence
continuity in your own payloads.

## Before you go live

- [ ] A real adapter is configured, and you've confirmed `poll()` returns data.
- [ ] PSK and static keys are generated, distributed, and stored outside the repo.
- [ ] Permission tokens have validity windows short enough that your revocation
      gap is acceptable — revocation takes effect at the next full check, not the
      next packet.
- [ ] Backpressure mode matches how much you care about silent loss.
- [ ] Shutdown is on every termination path, panics included.
- [ ] `events_evicted`, `events_dropped`, the ingested/dispatched gap (Rust), and `failed_shards`
      (Rust) are alerting.
- [ ] Package versions match across every Net package you install — the
      `net-mesh` and `net-mesh-sdk` crates, `@net-mesh/core` and `@net-mesh/sdk`
      on npm, `net-mesh` and `net-mesh-sdk` on PyPI, and the Go module — see
      [Versioning](/docs/reference/versioning).
