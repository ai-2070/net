---
title: Durable Logs (RedEX)
description: RedEX turns a channel into a durable, append-only log.
---

# Durable Logs with RedEX

RedEX provides an append-only log for channel events. Persistence and crash-loss
bounds depend on whether the file is opened persistent and on its fsync policy; the
default policy does not fsync each append. Consumers can read retained ranges or follow a
tail subscription.

The mental model is unromantic. A RedEX file is a named log. Producers append; consumers read; consumers can subscribe to the tail and receive new events as they land. There's no schema, no compaction, no transaction. The simplicity is the point — RedEX does one thing and the higher layers compose against that one thing.

## Opening a log

```rust
use net::adapter::net::redex::{Redex, RedexFileConfig, FsyncPolicy};
use net::adapter::net::channel::ChannelName;
use std::sync::Arc;

let redex = Arc::new(Redex::new().with_persistent_dir("/var/lib/net/redex"));

let cfg = RedexFileConfig::default()
    .with_persistent(true)
    .with_fsync_policy(FsyncPolicy::EveryN(100));

let file = redex.open_file(&ChannelName::new("sensors/lidar/front")?, cfg)?;
```

```typescript
import { Redex } from '@net-mesh/sdk';

const redex = new Redex({ persistentDir: '/var/lib/net/redex' });

const file = redex.openFile('sensors/lidar/front', {
  persistent: true,
  fsyncEveryN: 100n,
});
```

```python
from net_sdk.redex import Redex

redex = Redex(persistent_dir="/var/lib/net/redex")

file = redex.open_file(
    "sensors/lidar/front",
    persistent=True,
    fsync_every_n=100,
)
```

```go
import net "github.com/ai-2070/net/go"

redex := net.NewRedex("/var/lib/net/redex")
defer redex.Free()

file, err := redex.OpenFile("sensors/lidar/front", &net.RedexFileConfig{
    Persistent:  true,
    FsyncEveryN: 100,
})
```

`Redex` is the top-level manager: it owns the open files, handles the on-disk layout, and exposes per-channel handles. Opening a file (`open_file`, `openFile`, `OpenFile`) either opens an existing log or creates a fresh one; the config is honored only on the first open of a name. The same call shape applies whether the channel is in-memory or disk-backed; the difference is the persistent flag and a base directory configured on the `Redex` manager. Opening a persistent file on a manager that has no base directory fails. In Rust the `redex` types are also re-exported from `net_sdk::cortex`.

A persistent log lives in a channel directory, `<dir>/<channel>/` (each `/`-separated segment of the channel name is one directory level). That directory holds a small `manifest` file and one or more generation directories, `v0000000001/`, `v0000000002/` and so on. The manifest names the live generation, and the live generation directory holds the log itself: `idx`, the index file (20-byte records, one per event, fixed-size), `dat`, the data file (variable-size, packed), and `ts`, the timestamp file that age-based retention reads. A persistent retention sweep writes the surviving events into the next generation directory and then atomically swaps the manifest to point at it, so a crash mid-compaction leaves either the old generation or the new one live, never a mix. Recovery on reopen is bounded — the manager truncates any partial write at the tail of the live data file and rebuilds the in-memory sequence map from the index — so a crash mid-write costs you nothing structural.

## Appending

Append is the only write path. Events go in monotonically by sequence; the log is single-writer, and the writer is the channel's authoritative publisher.

```rust
let seq = file.append(payload)?;
```

```typescript
const seq = file.append(payload);
```

```python
seq = file.append(payload)
```

```go
seq, err := file.Append(payload)
```

`payload` is opaque bytes (`&[u8]` in Rust, a `Buffer` in TypeScript, `bytes` in Python, `[]byte` in Go). RedEX doesn't decode it, doesn't validate it, doesn't transform it. Append is synchronous in every binding — it returns the assigned sequence number, which is what consumers reference when they want to resume from a specific point. Sequence numbers are `u64`; TypeScript carries them as `bigint`.

For higher-throughput append paths, use the batched variant — it amortizes the index write and the fsync. It takes a list of payloads (a slice of `Bytes` in Rust) and returns the sequence of the _first_ event in the batch (`None` / `null` for an empty batch):

```rust
let first_seq = file.append_batch(&payloads)?;
```

```typescript
const firstSeq = file.appendBatch(payloads);
```

```python
first_seq = file.append_batch(payloads)
```

Go has no batched append; call `Append` once per payload.

## Reading

Three reading patterns cover the cases that come up.

**Read a specific range.** Useful for inspection, audit, and re-derivation:

```rust
let events = file.read_range(100, 200);
for event in events {
    process(event.entry.seq, &event.payload);
}
```

```typescript
const events = file.readRange(100n, 200n);
for (const event of events) {
  process(event.seq, event.payload);
}
```

```python
events = file.read_range(100, 200)
for event in events:
    process(event.seq, event.payload)
```

```go
events, err := file.ReadRange(100, 200)
if err != nil {
    return err
}
for _, event := range events {
    process(event.Seq, event.Payload)
}
```

The range read is synchronous and returns the retained events in the half-open range `[start, end)`. Evicted seqs are silently skipped. In Rust and Python the call returns the list directly and cannot fail; Go returns an `error` alongside it, and TypeScript throws `RedexError`. Outside Rust the event is flattened: the sequence is `event.seq` (`event.Seq` in Go) where Rust has `event.entry.seq`.

**Tail subscription.** A long-lived stream that delivers events as they land. A tail from sequence `n` delivers every retained event with `seq >= n` and then follows the log live, with no gap between the two. Pass `0` to start from the beginning of the log. This is the path consumers use for reactive workloads:

```rust
use futures::StreamExt;

let mut tail = file.tail(0);
while let Some(Ok(event)) = tail.next().await {
    process(event.entry.seq, &event.payload);
}
```

```typescript
const tail = await file.tail(0n);
for await (const event of tail) {
  process(event.seq, event.payload);
}
```

```python
for event in file.tail(from_seq=0):
    process(event.seq, event.payload)
```

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()

events, errs, err := file.Tail(ctx, 0)
if err != nil {
    return err
}
for event := range events {
    process(event.Seq, event.Payload)
}
if err := <-errs; err != nil {
    return err
}
```

The shape of the stream differs by binding:

- **Rust:** `tail(from_seq)` is synchronous and returns the stream immediately. Each item is a `Result<RedexEvent, RedexError>`; the `Err` surfaces a lagged or closed subscriber.
- **TypeScript:** `tail(fromSeq)` returns a promise for an async iterable. A lagged subscriber rejects the iteration with `RedexError`; closing the file ends it cleanly. Breaking out of the `for await` loop releases the native iterator.
- **Python:** `tail(from_seq=0)` returns a blocking iterator. `next()` waits for the next event, raises `RedexError` for a lagged subscriber, and stops when the file closes or you call the iterator's `close()`.
- **Go:** `Tail(ctx, fromSeq)` returns an event channel and an error channel. Both close when the file closes or `ctx` is cancelled; an error, if any, is sent on the error channel first.

**Resume from a cursor.** The tail-from-cursor flavor; useful for consumers that crash and restart and need to pick up where they left off. Same call, starting one past the last sequence the consumer finished:

```rust
let mut tail = file.tail(last_processed_seq + 1);
```

```typescript
const tail = await file.tail(lastProcessedSeq + 1n);
```

```python
tail = file.tail(from_seq=last_processed_seq + 1)
```

```go
events, errs, err := file.Tail(ctx, lastProcessedSeq+1)
```

The cursor is a sequence number. Persist it only after the consumer has completed
the corresponding work. On restart, resume from that checkpoint and make the
consumer idempotent because an event may be processed again around the checkpoint
boundary.

## Choosing durability

The fsync policy (`FsyncPolicy` in Rust) controls when the log is fsynced to disk. Four options, each with a different trade-off:

| Policy                                  | Worst-case loss on crash                                                 | Use for                                                               |
| --------------------------------------- | ------------------------------------------------------------------------ | --------------------------------------------------------------------- |
| `Never` (default)                       | Tail since last `close()` or `sync()`                                    | Telemetry, caches, best-effort logs                                   |
| `EveryN(N)`                             | ≤ N − 1 entries from the last sync point                                 | Most application state (start with `EveryN(100)`)                     |
| `Interval(d)`                           | ≤ d seconds of writes                                                    | State that must survive kernel panics                                 |
| `IntervalOrBytes { period, max_bytes }` | ≤ whichever of `period` elapsing or `max_bytes` accumulating fires first | Bursty workloads that need a byte ceiling on unsynced data under load |

TypeScript, Python and Go do not have the enum. They set the policy with two mutually exclusive fields on the file config: fsync every N appends (`fsyncEveryN`, `fsync_every_n`, `FsyncEveryN`) or fsync on a timer in milliseconds (`fsyncIntervalMs`, `fsync_interval_ms`, `FsyncIntervalMs`). Leaving both unset is `Never`; setting both is an error. `IntervalOrBytes` is available from Rust only.

Two invariants are worth committing to memory:

- **Closing the file always fsyncs**, regardless of policy. A clean shutdown loses nothing.
- **An explicit sync always fsyncs.** It's the explicit barrier when you need a hard durability point — for example, before acknowledging a write to a caller that's relying on persistence.

```rust
file.sync()?;   // durable when this returns Ok
file.close()?;  // final fsync, then closed
```

```typescript
await file.sync();   // durable when the promise resolves
await file.close();  // resolves after the final fsync
```

```python
file.sync()   # durable when this returns
file.close()  # final fsync, then closed
```

```go
if err := file.Sync(); err != nil { // durable when this returns nil
    return err
}
if err := file.Close(); err != nil { // final fsync, then closed
    return err
}
```

In Rust, Python and Go both calls block until the fsync has finished. In TypeScript both return a promise, because the fsync runs off the event loop: the data is durable only once the promise resolves, so `await` it. A failed fsync is reported the same way as any other failure in that binding: an `Err`, a rejected promise or raised `RedexError`, or a non-nil `error`. Do not ignore it; a failed close is a failed durability barrier. In Python, `net_sdk.redex.open_file_cm` is a context manager that closes the file on exit and raises if that close fails.

Pick the loosest policy you can tolerate. The default (`Never`) is fastest and is the right answer for the large class of channels where loss-on-crash of the most recent events is acceptable.

## Retention

Logs grow without bound by default. To put a ceiling on size, configure retention on the file config:

```rust
let cfg = RedexFileConfig::default()
    .with_retention_max_bytes(1024 * 1024 * 1024)  // 1 GB
    .with_retention_max_age(Duration::from_secs(86400 * 7));  // 7 days
```

```typescript
const cfg = {
  retentionMaxBytes: 1024n * 1024n * 1024n, // 1 GB
  retentionMaxAgeMs: 7n * 86_400_000n, // 7 days
};
```

```python
cfg = dict(
    retention_max_bytes=1024 * 1024 * 1024,  # 1 GB
    retention_max_age_ms=7 * 86_400_000,  # 7 days
)
```

```go
cfg := &net.RedexFileConfig{
    RetentionMaxBytes: 1024 * 1024 * 1024, // 1 GB
    RetentionMaxAgeMs: 7 * 86_400_000,     // 7 days
}
```

Pass the config when you open the file: as the second argument in Rust, TypeScript and Go, and as keyword arguments in Python (`redex.open_file(name, **cfg)`). A third cap, on event count, is spelled `with_retention_max_events`, `retentionMaxEvents`, `retention_max_events` and `RetentionMaxEvents`.

Retention does not run on append. It runs when something sweeps the file, and on a channel that is not replicated that something is you: call the sweep from a periodic background task, for one file or for every file the manager has open.

```rust
file.try_sweep_retention()?;   // this file
redex.try_sweep_retention()?;  // every open file
```

```typescript
await file.sweepRetention(); // this file
await redex.sweepRetention(); // every open file
```

```python
file.sweep_retention()   # this file
redex.sweep_retention()  # every open file
```

```go
if err := file.SweepRetention(); err != nil { // this file
    return err
}
if err := redex.SweepRetention(); err != nil { // every open file
    return err
}
```

The Python calls above block the calling thread while a persistent file compacts; in asyncio code, `await net.AsyncRedexFile(file).sweep_retention()` runs the sweep on a worker thread instead of the event loop.

A sweep evicts events past the retention horizon from the in-memory index and, for a persistent file, compacts the on-disk files in the same step. If you configure more than one cap, the sweep applies whichever cuts deepest. A file with no cap configured is left untouched. A cap you configure and never sweep is not enforced. Replication does not change that: a replicated channel is swept by its runtime only under disk pressure with the evict-oldest policy, so it needs the same periodic sweep.

Trimming a persistent file rewrites everything that stays, so sweeping a full log often is expensive: each sweep rewrites the whole file to drop a few events. `with_retention_slack(true)` in Rust (`retentionSlack` in TypeScript, `retention_slack` in Python and C, `RetentionSlack` in Go) makes a sweep leave a persistent file alone until it is more than an eighth over its count or byte cap, and then trim it to the cap. Plan for the disk to hold the cap plus an eighth, plus what is appended between sweeps. The age cap stays exact. It is off by default.

A sweep can fail only on a persistent file, when compacting the on-disk files fails. The call then reports an error (TypeScript rejects, Python raises `RedexError`, Go returns `ErrRedex`, C returns `NET_ERR_REDEX`) and evicts nothing, in memory or on disk, so the cap is still unapplied and the next sweep retries. The manager call sweeps every file even when one fails and reports the first failure. Rust also keeps `sweep_retention()`, which logs a failure and returns nothing, for a heartbeat that has nowhere to report to.

Retention only affects the head of the log: a sweep drops the oldest events and never reorders or rewrites the ones that remain. A range read that starts below the lowest retained sequence gets only what is left; evicted sequences are skipped without an error. A new tail that starts there gets nothing at all: its first and only item is the lagged-history error (`RedexError::Lagged` in Rust; the TypeScript iteration rejects, Python raises `RedexError`, Go sends the error on the error channel, C's `net_redex_tail_next` returns a negative code). A consumer resuming from a checkpoint must handle that error rather than treat the ended stream as complete: it means the events between its checkpoint and the retained head are gone. Decide whether that gap is acceptable, read what is left with a range read, and tail again from one past the last sequence you read. In Rust, `file.lowest_retained_seq()` gives the lowest `from_seq` that will not lag.

## Replication

A RedEX log on a single node lives and dies with that node's disk. To put a channel on more than one node, enable replication on the file config:

```rust
use net::adapter::net::redex::{ReplicationConfig, PlacementStrategy};

// First, install the replication plumbing on the Redex manager:
redex.enable_replication(mesh.clone());

// Then open the channel with replication configured:
let cfg = RedexFileConfig::default()
    .with_replication(Some(
        ReplicationConfig::new()
            .with_factor(3)
            .with_heartbeat_ms(500),
    ));
let file = redex.open_file(&ChannelName::new("sensors/lidar/front")?, cfg)?;
```

```typescript
// First, install the replication plumbing on the Redex manager:
redex.enableReplication(mesh);

// Then open the channel with replication configured:
const file = redex.openFile('sensors/lidar/front', {
  replication: { factor: 3, heartbeatMs: 500n },
});
```

```python
# First, install the replication plumbing on the Redex manager:
redex.enable_replication(mesh)

# Then open the channel with replication configured:
file = redex.open_file(
    "sensors/lidar/front",
    replication=True,
    replication_factor=3,
    replication_heartbeat_ms=500,
)
```

```go
// First, install the replication plumbing on the Redex manager:
if err := redex.EnableReplication(mesh); err != nil {
    return err
}

// Then open the channel with replication configured:
file, err := redex.OpenFile("sensors/lidar/front", &net.RedexFileConfig{
    Replication: &net.RedexReplicationConfig{Factor: 3, HeartbeatMs: 500},
})
```

`mesh` is the node the manager replicates over: an `Arc<MeshNode>` in Rust (`mesh.node().clone()` from an SDK `Mesh`), a `MeshNode` from `@net-mesh/sdk` in TypeScript, and a `*MeshNode` in Go. Python takes the native `net.NetMesh`, not the `net_sdk.MeshNode` wrapper.

Enabling replication installs the per-`Redex` router on the mesh's replication subprotocol. After that, opening a channel with a replication config spawns a per-channel replication coordinator: placement, leader election (deterministic by RTT and health), heartbeat-based liveness, and sync requests that bring replicas up to date. Opening a replicated channel on a manager that has not enabled replication fails.

Open the channel with the same config on every node that should take part. With the default placement, the nodes that open it pick `factor` replicas among themselves and elect a leader; append on the leader. To name the replicas yourself, use pinned placement: `PlacementStrategy::Pinned` in Rust, `placement: 'pinned'` with `pinnedNodes` in TypeScript, `replication_placement="pinned"` with `replication_pinned_nodes` in Python, and `PlacementPinned` with `PinnedNodes` in Go.

The manager holds a reference to the node until replication is disabled (`disable_replication`, `disableReplication`, `DisableReplication`). In TypeScript, `await redex.disableReplication()` before `node.shutdown()`, which is refused while the manager still holds the node.

Replication has its own [reference page](/docs/reference/replication-config) with
placement strategies, bandwidth budgets, and failure modes. A configured factor
still depends on eligible nodes, reachable routes, catch-up, and enough retained
history to bring a replica current.

## When to reach for RedEX directly

Most application code doesn't open RedEX files by hand — it uses CortEX or NetDB, which open RedEX files on its behalf and give you a higher-level surface. You reach for RedEX directly in three cases.

The first is **append-only data that doesn't need a fold**. Audit logs, event sourcing for systems that don't have a current-state question to ask, raw telemetry that downstream consumers will fold themselves.

The second is **custom domain models**. CortEX ships with tasks and memories; if you need a different model, there are two ways. When it is one row per key over JSON events, a [view](/docs/guides/cortex-folds#views-a-read-model-without-writing-a-fold) describes it as data, in every binding. For anything else you implement `RedexFold<State>` against a RedEX log directly, which is Rust-only.

The third is **operational tooling**. Replaying a log, inspecting a range, exporting to another store, validating chain integrity — all of these are RedEX-level operations.

In all three cases, the surface is the same: open a file, append, read, subscribe. RedEX is small enough that the entire API fits on one screen.
