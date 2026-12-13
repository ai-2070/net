---
title: Troubleshooting
description: Diagnose empty discovery, stalled reads, routing failures, and other common Net symptoms.
---

# Troubleshooting

Use the observed symptom and counters below to distinguish asynchronous behavior
from code, configuration, routing, or authorization failures. The symptoms and
their causes are the same in every binding; where a binding names a counter or
a setting differently, the section gives each spelling.

## `poll()` returns nothing, but `ingest()` succeeded

**Most common by far.** `poll()` reads **through the adapter**, not out of the
local ring buffer. The default bus uses the no-op adapter, which accepts batches
and discards them: `EventBusConfig::default()` in Rust, a TypeScript or Python
`NetNode` with no transport configured, and a Go `Config` with `Net` left nil.
There is nothing to read back.

```rust
let stats = bus.stats();
// events_ingested = 2, events_dispatched = 2, and poll() still returns []
```

```typescript
const stats = node.stats();
// eventsIngested = 2n, eventsDropped = 0n, and poll() still returns no events
```

```python
stats = node.stats()
# events_ingested = 2, events_dropped = 0, and poll() still returns no events
```

```go
stats, err := bus.Stats()
// EventsIngested = 2, EventsDropped = 0, and Poll still returns no events
```

That's not a failure — the events were ingested and dispatched, into a sink that
throws them away. The readable adapters are Redis, JetStream, and the mesh (Go's
`Config` offers only the mesh). Pick one; see the
[Quickstart](/docs/start/quickstart#reading-events-back).

## Events vanish on exit

If you drop the bus without shutting it down, anything still in a ring buffer
is lost. Call `shutdown().await` in Rust, `await node.shutdown()` in TypeScript,
`node.shutdown()` in Python (or let a `with NetNode(...)` block do it), and
`Shutdown()` in Go.

In Rust this is detectable rather than silent: a bus dropped without shutdown
logs a warning through `tracing`, and a shutdown that has to give up on
in-flight producers sets `EventBusStats::shutdown_was_lossy`, readable after
`shutdown_via_ref()`. Check that flag in tests and treat it as a bug in your
shutdown path, not a routine event. The other bindings report neither.

A panic that short-circuits your shutdown path does the same thing.

## A re-announced capability doesn't show up

`min_announce_interval` defaults to **10 seconds**. Announcements inside that
window coalesce: the node's own capability index and stored announcement are
updated at once (so self-queries and late-joiner session pushes see the newest
capabilities), and one trailing-edge flush re-broadcasts the newest version at
the end of the window. A peer can therefore see a re-announcement up to 10
seconds after you made it.

If you're testing announce behaviour and a second announcement seems to
disappear, it is almost always still waiting for that flush. Assert against the
host's self-index or an RPC rather than a peer's view, or wait out the window.
In Rust you can lower the interval with
`MeshNodeConfig::with_min_announce_interval`. The TypeScript, Python and Go
bindings have no setting for it and keep the 10-second default.

Older releases, which had a separate `start_arc`, dropped an in-window
re-announce on a node started with a bare `start()`. Current releases have one
`start`, and the trailing-edge flush always runs.

## Discovery returns nothing on a fresh node

Capability and island folds are **local views that converge**. A node sees its
own announcements immediately; peer-hosted entries appear only once their
announcements propagate. An empty result seconds after startup usually means
"not converged yet", not "nothing exists".

On an isolated node, only self-hosted entries will match.

## Regex filters match nothing

The `regex` feature is **off by default**, and it **fails closed**. A peer can
still send you a regex pattern, but a node built without the feature treats it
as matching nothing — no error, no warning. If you rely on regex predicates in
Rust, enable the feature explicitly. The TypeScript, Python and Go packages are
built without it, so on those bindings a regex matcher always matches nothing.
See [Install](/docs/start/install/rust#feature-flags).

## A capability call fails with `NoRoute`

The error is `RpcError::NoRoute` in Rust, `RpcNoRouteError` in TypeScript and
Python, and an `RpcError` whose `Kind` is `RpcKindNoRoute` in Go.

No node in the local capability index advertises that service. Either the
provider hasn't announced yet (see convergence above), its announcement hasn't
reached this node, or the service name doesn't match exactly — names are plain
strings compared exactly, with no normalization.

If several nodes serve it and calls fail intermittently, check the proximity
graph's health view. A service-name call (`call_service_typed` in Rust,
`callService` in TypeScript, `call_service` in Python, `CallService` in Go)
skips candidates reported unhealthy, and with all candidates unhealthy you get
`NoRoute` rather than a timeout.

## Handshake never completes

The Net adapter is a Noise `NKpsk0` session between two **named** peers, and it
is not symmetric:

- both sides need the **same PSK**;
- the **initiator** must already hold the responder's static **public** key;
- the **responder** holds the keypair.

An initiator with the wrong responder public key (`peer_static_pubkey` in Rust,
`peerPublicKey` in TypeScript, `mesh_peer_public_key` in Python,
`PeerPublicKey` in Go), or a mismatched PSK, fails the handshake rather than
falling back to anything. In Rust, check `handshake_retries` /
`handshake_timeout` (set together with `NetAdapterConfig::with_handshake`)
before assuming a network problem. The other bindings use the defaults, three
retries and a five-second timeout.

For peers behind NAT, see [NAT and traversal](/docs/guides/nat-and-traversal) —
and note that `port-mapping` (UPnP-IGD / NAT-PMP) is off by default because it
modifies router state.

## Ingest succeeds but events are dropped

When a shard's ring buffer fills, the backpressure mode decides what happens,
and only the default drops an event while the ingest call still succeeds. The
dropped counter (`stats().events_dropped` in Rust and Python, `eventsDropped` in
TypeScript, `EventsDropped` in Go) counts **refusals**, so it does not see that
case: under `DropOldest` it stays at zero while events are lost. The eviction is
counted only per shard, in the Rust core's `EventBus::shard_stats()`, which no
SDK or binding exposes. Elsewhere, compare what you ingested with what the
consumer received.

- `DropOldest` (default) — evicts the oldest buffered event and accepts the new
  one, so the call succeeds and nothing tells the producer;
- `DropNewest` — refuses the incoming event, and the ingest call fails;
- `Sample { rate }` (Rust only) — refuses the incoming event with a `Sampled`
  error; sampling one in `rate` is not implemented yet;
- `FailProducer` — refuses the incoming event, and the ingest call fails.

If you need to know about drops at the call site, move off `DropOldest`.
`FailProducer` states that intent; today it behaves exactly like `DropNewest`.
The batch ingest forms report refusals as a short count rather than an error.

## Throughput doesn't improve when I shard the spend policy

It won't. Contention benchmarks put the atomic accounting unit at the
`(day, network, asset)` counter row, but logically independent traffic currently
benchmarks identically to maximum same-counter contention — the coupling is the
global file lock, not accounting authority. Don't design around per-capability
parallelism until the store backend changes. See
[Spend policy](/docs/payments/spend-policy-and-approvals).

## Doc examples don't compile

The Rust snippets on the Quickstart and Payments pages are compiled in CI as
[`docs_quickstart.rs`](https://github.com/ai-2070/net/blob/master/net/crates/net/examples/docs_quickstart.rs)
and
[`docs_payments.rs`](https://github.com/ai-2070/net/blob/master/net/crates/net/payments/examples/docs_payments.rs).
If a snippet on those pages doesn't build against your version, check your
package version first — and then please file it, because it means the example
and the page have drifted.

## Getting more signal

- The bus's `stats()` — in Rust: ingested, dropped, dispatched, batches, and the
  lossy-shutdown flag, all atomic and lock-free. TypeScript, Python and Go
  carry ingested, dropped and a batches-dispatched count. Under the default
  `DropOldest` mode the dropped count never moves, so batches-dispatched is the
  counter that shows the bus making progress.
- The `has_more`, `failed_shards`, and `stalled_shards` fields on a Rust
  `ConsumeResponse` surface adapter-health conditions worth alerting on. The
  other bindings' poll responses carry only `has_more`.
- [Deck](/docs/reference/deck) — live cluster view including a failures tab and
  an nRPC call tail.
