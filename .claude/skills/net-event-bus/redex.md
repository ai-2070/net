# RedEX — local append-only log

RedEX is the **per-channel local persistence layer**. Not a database. Not a cluster. Not a broker. A `Redex` handle owns a directory; an open `RedexFile` is a single channel's append-only log on that node. Each node decides what to keep; there's no shared retention policy and no consensus. Replication is opt-in per file via `RedexFileConfig::replication` — covered separately at the end.

The bus is transient. RedEX is what you reach for when "I need to survive a node restart" or "I need to fold this stream into a CortEX state."

---

## Mental model

- **A `Redex` is a manager**, like a connection pool. One per process. Created with `Redex::new()` (in-memory, default) or `Redex::new().with_persistent_dir(path)` (disk-backed; a builder method, not a constructor).
- **A `RedexFile` is one channel.** Open via `redex.open_file(&ChannelName, config)`. Cheap to keep open; cheap to clone (`RedexFile` is `Arc`-internal).
- **Sequence numbers are local to the file**, allocated in order under the file's lock on `append`. The first event lands at `seq = 0`; a tail delivers events in seq order.
- **Retention is per-file**, configured at open time (`RedexFileConfig::with_retention_max_events / _max_bytes / _max_age`). Retention does not run on append, and the substrate doesn't run a global sweep, so a cap you configure and never sweep is not enforced. Call the sweep on a cadence, per file or on the manager for every open file: `sweep_retention()` in Rust and Python, `sweepRetention()` in TypeScript (async), `SweepRetention()` in Go, `net_redex_file_sweep_retention` / `net_redex_sweep_retention` in C.
- **Persistence isn't the default.** `RedexFileConfig::with_persistent(false)` is the in-memory mode (events vanish on close); `with_persistent(true)` writes `idx` / `dat` / `ts` files under a per-channel directory in the manager's base dir (inside the live `v<N>/` generation directory that the channel's `manifest` file names; a persistent sweep compacts into the next generation and flips the manifest) and survives restart. The disk-backed mode requires `with_persistent_dir(path)` on the manager; without it the open fails with `RedexError::Channel`.
- **Reopen returns the live handle.** `redex.open_file(...)` on a name that is already open returns the existing file and ignores the new config — except replication: a reopen whose `ReplicationConfig` differs from the original (including adding or dropping it) returns `RedexError::Channel`.
- **RedEX is keyless and has no deletes.** `RedexFlags::TOMBSTONE` is defined but reserved for a future compaction; no public append sets it. The application decides what "the same record" means.

---

## When to reach for RedEX

| Need | Use |
|---|---|
| "Survive a node restart with the last hour of events" | `RedexFileConfig::with_persistent(true)` + `with_retention_max_age(1h)` |
| "Tail this channel + apply each event into in-memory state" | `RedexFile::tail(from_seq)` + a fold loop (or `CortEX` — see `cortex.md`) |
| "Replay everything from offset N" | `RedexFile::read_range(N, end_seq)` |
| "Fan out to multiple consumers locally" | Each consumer calls `tail()` independently — they're independent cursors |
| "Need cross-node durability" | Pair with `ReplicationConfig` (detailed below) or use the Redis / JetStream adapter on the bus instead |
| "Need queryable state, not a log" | `cortex.md` — RedEX is the substrate for CortEX |

---

## Rust

```rust
use futures::StreamExt;
use net::adapter::net::channel::ChannelName;
use net::adapter::net::redex::{Redex, RedexFileConfig};
use std::time::Duration;

let redex = Redex::new().with_persistent_dir("/var/lib/net/redex");
let file = redex.open_file(
    &ChannelName::new("orders/audit")?,
    RedexFileConfig::new()
        .with_persistent(true)
        .with_retention_max_events(1_000_000)
        .with_retention_max_age(Duration::from_secs(7 * 24 * 3600)),
)?;

file.append(b"event-1")?;
file.append(b"event-2")?;

// Bounded read of the retained events in [start, end)
for event in file.read_range(0, file.next_seq()) {
    println!("seq={} payload={}", event.entry.seq, event.payload.len());
}

// Tail: every retained event with seq >= 0, then live appends
let mut tail = file.tail(0);
while let Some(event) = tail.next().await {
    let event = event?;   // Err(RedexError::Lagged) if this subscriber fell behind
    // ...
}

file.sync()?;   // fsync now, whatever the policy
file.close()?;  // final fsync; outstanding tails see Closed
```

**Key facts:**
- `Redex::new()` is in-memory. `Redex::new().with_persistent_dir(path)` is disk-backed but still requires `RedexFileConfig::with_persistent(true)` per file. `open_file` takes a `&ChannelName` (`ChannelName::new("orders/audit")?`); there is no `FromStr`.
- `append(&[u8])` returns `Result<u64, RedexError>` — the allocated seq. `append_batch(&[Bytes])` is per-batch atomic and returns the first seq (`None` for an empty batch).
- `append_postcard(&value)` serializes a `serde::Serialize` value with postcard. `append_inline(&[u8; 8])` stores an exactly-8-byte payload inside the 20-byte index entry (no heap segment).
- `tail(from_seq)` is synchronous and returns a `Stream<Item = Result<RedexEvent, RedexError>>`: it backfills every retained event with `seq >= from_seq`, then follows live appends, with no gap between the two. Each subscriber gets its own buffer of `tail_buffer_size` (default 1024). If the backfill is larger than that, or retention already dropped events at or above `from_seq`, the first item is `Err(RedexError::Lagged)`. A live subscriber that falls that far behind is disconnected, and the `Lagged` error is sent best-effort into its already-full buffer: under sustained saturation it can be dropped, and the stream then ends with no error at all. A tail you did not end yourself (by dropping it) that ends while the file is still open is a lag: re-tail from the last seq you handled **plus one** — `from_seq` is inclusive, so re-tailing from the handled seq replays that event. That recovers a tail that had been delivering. A `Lagged` that arrives **first**, before any event, does not clear by re-tailing from the same place: the backfill is too large for the buffer, or `from_seq` is below what retention kept. Read the history with `read_range` in chunks instead, then tail from one past the last seq read; to skip a retention gap knowingly, `file.lowest_retained_seq()` (`None` for an empty file) is the lowest `from_seq` that will not lag.
- `read_range(start, end)` returns the retained events in `[start, end)` from memory; evicted seqs are silently skipped. A `RedexEvent` is `{ entry, payload }`, so the seq is `event.entry.seq`. `len()` counts retained events; `next_seq()` is the next seq to assign — use it, not `len()`, as the end bound.
- `sync()` is a manual flush. `FsyncPolicy` is **`Never` by default** — appends don't fsync (`close()` still syncs); lowest latency, fine for telemetry / best-effort logs. Tighter bounds opt in: `EveryN(u64)` fsyncs after every N appends (off the hot path), `Interval(Duration)` fsyncs on a timer, and `IntervalOrBytes { period, max_bytes }` fsyncs when either the interval elapses **or** that many bytes accumulate. There is no `Periodic` or `Always` variant.
- `sweep_retention()` is the manual retention-trim call; call on a cadence (a tokio task in your application) when you want trim to run. It logs a failed disk compaction and returns nothing. `try_sweep_retention()` returns that failure, and a failed sweep evicts nothing, so the cap is still unapplied. The TypeScript, Python, Go and C sweeps all report it (reject, `RedexError`, `ErrRedex`, `NET_ERR_REDEX`).
- `append_and_fold(&value, &mut state, |value, state| …)` postcard-serializes `value`, appends it, then runs your closure on `state` — the in-line fold path for updating local state in the same call. (The `RedexFold<State>` trait is what `CortexAdapter` takes; see `cortex.md`.)

## Python

```python
from net_sdk.redex import Redex, RedexError

redex = Redex(persistent_dir="/var/lib/net/redex")
file = redex.open_file(
    "orders/audit",
    persistent=True,
    retention_max_events=1_000_000,
    retention_max_age_ms=7 * 24 * 3600 * 1000,
)

file.append(b"event-1")
last = file.append(b"event-2")  # append returns the seq

for event in file.read_range(0, last + 1):
    print(event.seq, len(event.payload))

# Tail: backfill from seq 0, then follow live; blocks between events
tail = file.tail(from_seq=0)
for event in tail:
    print(event.seq, event.payload)  # call tail.close() to stop

file.sync()
file.close()
```

**Key facts:**
- `Redex(persistent_dir=None)` is the only constructor; without a directory it is in-memory only. Import from `net_sdk.redex` (re-exported from the `net` binding).
- `open_file(name, *, ...)` keyword arguments: `persistent`, `fsync_every_n`, `fsync_interval_ms` (mutually exclusive; leave both unset for no fsync on append), `retention_max_events`, `retention_max_bytes`, `retention_max_age_ms`, `retention_slack`, and `replication=True` with the `replication_factor`, `replication_heartbeat_ms`, `replication_placement`, `replication_pinned_nodes`, `replication_leader_pinned`, `replication_on_under_capacity`, `replication_on_behind_retention`, `replication_budget_fraction`, `replication_placement_metadata`, `replication_quiet_when_idle` and `replication_peer_sync_bytes_per_s` tuning arguments. Any `replication_*` argument without `replication=True` raises `RedexError`. The memory cap and tail buffer size are Rust-only. `net_sdk.redex.open_file_cm(redex, name, **config)` closes the file on scope exit and raises if that close fails.
- `len(file)` is the retained-event count; there is no `len()` method and no `next_seq`. Use the seq `append` returned as the range bound.
- `tail(from_seq=0)` returns a blocking iterator. It raises `RedexError` when the `Lagged` error arrives (an oversized backfill, a `from_seq` below what retention kept, a live subscriber that fell behind), and stops when the file closes or you call its `close()`. The live-lag signal is best-effort, as in Rust: under sustained saturation it is dropped and the iterator simply stops (`StopIteration`) with no error, so a tail that ends while the file is still open, and that you did not `close()` or cancel yourself (both end it cleanly), is a lag. Re-tail from the last seq you handled plus one: `from_seq` is inclusive. A `RedexError` before the first event is the backfill case and does not clear by re-tailing there: `read_range` the retained history (a range starting below retention returns what is left), then tail from one past the last seq read. Python has no `lowest_retained_seq`. It is sync only; for asyncio, `await net.AsyncRedexFile(file).tail(from_seq)` gives an async iterator with the same behaviour (`StopAsyncIteration`).
- `sweep_retention()` (on the file or the `Redex` manager) is synchronous and raises `RedexError` when a persistent compaction fails. On `AsyncRedexFile` it is a coroutine: `await af.sweep_retention()` runs the sweep on a worker thread, off the event loop.
- `RedexError` is the catchable; its message names the failing call (`open_file: …`, `append: …`).
- Tail iteration releases the GIL (`py.detach`) while it waits — long-running tail loops don't starve other Python threads.

## Node

```ts
import { Redex } from '@net-mesh/sdk';

const redex = new Redex({ persistentDir: '/var/lib/net/redex' });
const file = redex.openFile('orders/audit', {
  persistent: true,
  retentionMaxEvents: 1_000_000n,
  retentionMaxAgeMs: 7n * 24n * 3600n * 1000n,
});

file.append(Buffer.from('event-1'));
const last = file.append(Buffer.from('event-2')); // bigint seq
for (const event of file.readRange(0n, last + 1n)) {
  console.log(event.seq, event.payload.length);
}

const tail = await file.tail(0n); // backfill from seq 0, then live
for await (const event of tail) {
  // event.seq, event.payload; break to release the iterator
}

await file.sync();  // async — disk I/O off the event loop
await file.close(); // async — same
```

**Key facts:**
- `openFile`, `append`, `appendBatch`, `readRange` and `len` are synchronous; `tail(fromSeq)` returns a promise for an async iterable. A lagged subscriber rejects the iteration with `RedexError`, except that a dropped live-lag signal (sustained saturation) ends the iteration cleanly, so treat an end while the file is still open, that you did not cause by breaking out or closing the tail, as a lag; re-tail from the last seq you handled plus one (`fromSeq` is inclusive).
- `RedexFile.sync()` and `RedexFile.close()` are **async** (return `Promise<void>`). Awaiting them matters: an un-awaited `close()` can let the process exit before the fsync lands.
- `BigInt` for sequence numbers and retention caps (`retentionMaxEvents`, `retentionMaxBytes`, `retentionMaxAgeMs`, `fsyncEveryN`) — JS numbers lose precision past 2^53. `fsyncIntervalMs` is a plain number.
- Per-channel config fields are camelCase (`heartbeatMs`, `pinnedNodes`, `placementMetadata`, `quietWhenIdle`). Enum *values* are kebab-case strings: `placement` is `'standard'` / `'pinned'` / `'colocation-strict'`, `onUnderCapacity` is `'withdraw'` / `'evict-oldest'` (Python uses the snake-case forms, `'colocation_strict'`).
- `redex.disableReplication()` returns a **Promise**. `await` it before `node.shutdown()`, which needs the node's only reference and otherwise can still find the replication runtimes holding it.

## Go

```go
import net "github.com/ai-2070/net/go"

redex := net.NewRedex("/var/lib/net/redex") // "" for heap-only
defer redex.Free()

file, err := redex.OpenFile("orders/audit", &net.RedexFileConfig{
    Persistent:         true,
    RetentionMaxEvents: 1_000_000,
    RetentionMaxAgeMs:  7 * 24 * 3600 * 1000,
})
if err != nil { /* … */ }
defer file.Close()

if _, err := file.Append([]byte("event-1")); err != nil { /* … */ }
last, err := file.Append([]byte("event-2"))
if err != nil { /* … */ }

events, _ := file.ReadRange(0, last+1)
for _, event := range events {
    fmt.Println(event.Seq, len(event.Payload))
}

// Tail: backfill from seq 0, then live; cancel ctx to stop
ctx, cancel := context.WithCancel(context.Background())
defer cancel()
tailEvents, errs, err := file.Tail(ctx, 0)
if err != nil { /* … */ }
for event := range tailEvents {
    _ = event
}
if err := <-errs; err != nil { /* … */ }
```

**Key facts:**
- `Redex` and `RedexFile` guard the native handle with a `sync.RWMutex`: ordinary calls share the read lock and `Free` / `Close` take the write lock, so a concurrent close cannot free the handle under an in-flight call.
- `runtime.SetFinalizer` only frees the native handle if you drop it; it does not close the file. Call `Close()` explicitly — it runs the final fsync and returns its error.
- `OpenFile` returns `ErrRedex` both for a malformed replication config and for `Replication` set without a prior `EnableReplication(mesh)`; test with `errors.Is(err, net.ErrRedex)`. Placement and disk-pressure values are the constants `PlacementStandard` / `PlacementPinned` / `PlacementColocationStrict` and `UnderCapacityWithdraw` / `UnderCapacityEvictOldest`.
- `Len()` counts retained events; use the seq `Append` returned as the `ReadRange` bound.

## C

```c
#include "net.h"         /* net_free_string */
#include "net_cortex.h"  /* RedEX, CortEX, NetDb */

net_redex_t* redex = net_redex_new("/var/lib/net/redex");  /* NULL = heap-only */
net_redex_file_t* file;
const char* cfg =
    "{\"persistent\":true,"
    " \"retention_max_events\":1000000,"
    " \"retention_max_age_ms\":604800000}";
int rc = net_redex_open_file(redex, "orders/audit", cfg, &file);
if (rc != 0) { /* -103 NET_ERR_REDEX */ }

uint64_t seq;
net_redex_file_append(file, (const uint8_t*)"event-1", 7, &seq);

char* json; size_t len;
net_redex_file_read_range(file, 0, seq + 1, &json, &len);
/* JSON array of {"seq", "payload_hex", "checksum", "is_inline"} */
net_free_string(json);

net_redex_tail_t* tail;
net_redex_file_tail(file, /*from_seq*/ 0, &tail);
while ((rc = net_redex_tail_next(tail, /*timeout_ms*/ 100, &json, &len)) >= 0) {
    if (rc == 0) { /* one event as JSON */ net_free_string(json); }
    else if (rc == NET_ERR_STREAM_ENDED) break;  /* 1 = timeout, poll again */
}
net_redex_tail_free(tail);

net_redex_file_sync(file);
net_redex_file_close(file);
net_redex_file_free(file);
net_redex_free(redex);
```

**Key facts:**
- Every handle (`net_redex_t`, `net_redex_file_t`, `net_redex_tail_t`) is opaque; pass handles by pointer, free with the matching `*_free` call.
- `net_redex_open_file` / `net_redex_file_tail` pre-zero `*out_handle` / `*out_cursor` on entry, so a cgo / C consumer reading the slot after a non-zero return sees null rather than stale stack data.
- The config JSON keys are `persistent`, `fsync_every_n`, `fsync_interval_ms`, `retention_max_events`, `retention_max_bytes`, `retention_max_age_ms`, `retention_slack` and `replication` (a JSON object). Unknown keys are ignored, not rejected, so a misspelt key silently drops that setting.
- Events cross the boundary as JSON with a hex payload. `net_redex_file_read_range_bytes` and `net_redex_tail_next_bytes` give the same events with the payload as bytes, in the record layout `net_cortex.h` describes; use them for large or frequent payloads, and free the buffer with `net_free_bytes(buf, len)`. `net_redex_tail_next` (and its `_bytes` form) returns `0` with an event, `1` on timeout, `2` (`NET_ERR_STREAM_ENDED`) when the file closes, or a negative error (a lagged tail is one). A dropped live-lag signal also surfaces as `2`, so `NET_ERR_STREAM_ENDED` while the file is still open, on a tail you did not close yourself, means a lag: re-tail from the last seq you handled plus one (`from_seq` is inclusive). `timeout_ms == 0` waits indefinitely.

---

## Cross-binding gotchas

- **Reopen ignores the new config, except replication.** `redex.open_file("foo", cfg_a)` then `redex.open_file("foo", cfg_b)` returns the live file opened with `cfg_a`; persistence, fsync and retention in `cfg_b` are silently ignored. Only the replication config is compared: adding it, dropping it, or changing it returns `RedexError::Channel`. To change a channel's config, close it and reopen.
- **`sweep_retention()` is manual.** Retention does not run on append and the substrate doesn't run a global retention task; you call it on a cadence from your application. Forgetting this is the most common "why is my disk filling up?" misconfiguration.
- **A sweep of a full persistent file rewrites the whole file.** If you sweep often, set `retention_slack` (Rust `with_retention_slack(true)`, TypeScript `retentionSlack`, Go `RetentionSlack`): a sweep then waits until the file is more than an eighth over its count or byte cap. Budget disk for the cap plus an eighth. Age stays exact; off by default.
- **`append_batch` is per-batch atomic, not cross-batch.** All events in a single call land contiguously or none do; nothing serializes two distinct `append_batch` calls.
- **A tail replays, then follows.** `tail(from_seq)` delivers every retained event with `seq >= from_seq` before live ones, so `tail(0)` is a full replay of what is retained. The backfill must fit in the tail buffer (`tail_buffer_size`, default 1024 events, Rust-configurable); a larger backlog, or a `from_seq` below what retention kept, yields a lagged error first. For a long history, `read_range` in chunks, then `tail(next_seq)`.
- **`RedexEvent::payload` is `Bytes` (zero-copy) in Rust.** The other bindings get a copy: Python `bytes`, a Node `Buffer`, and in Go a `[]byte` decoded from the FFI's hex JSON (C sees the `payload_hex` string itself).

---

## Replication

For cross-node durability, pair `RedexFileConfig::with_replication(Some(ReplicationConfig { … }))` with a prior `Redex::enable_replication(mesh)` call. The per-channel replication runtime runs a 4-state machine (`Idle / Replica / Candidate / Leader`) over the `SUBPROTOCOL_REDEX` wire codec; nearest-RTT election with NodeId tiebreak, pull-based catch-up, bandwidth-budget gated.

```rust
redex.enable_replication(mesh.clone());   // mesh: Arc<MeshNode>
let file = redex.open_file(
    &ChannelName::new("orders/audit")?,
    RedexFileConfig::new()
        .with_persistent(true)
        .with_replication(Some(ReplicationConfig {
            factor: 3,
            placement: PlacementStrategy::Standard,
            heartbeat_ms: 500,
            ..ReplicationConfig::default()
        })),
)?;
```

Two things must happen. `enable_replication(mesh)` installs the per-`Redex` router on the mesh's `SUBPROTOCOL_REDEX` dispatch (`0x0E00`) — idempotent, safe from multiple call sites. Then each `open_file` with `replication: Some(_)` spawns **one Tokio task per channel** (the coordinator: placement, election, heartbeats, sync). Use the *same* `RedexFileConfig` on every node that should take part. Nothing else is needed: the runtime picks the replicas, joins, and elects a leader by itself; write on the leader.

### `ReplicationConfig` fields — ranges, defaults, and what they cost

| Field | Range | Default | Notes |
|---|---|---|---|
| `factor: u8` | `[1, 16]` | `3` | Replicas *including* the leader. `1` collapses to single-node-with-coordinator (useful for testing the daemon lifecycle without peers). The `16` ceiling is conservative — heartbeat fanout makes overhead superlinear above ~8. **When `placement = Pinned(nodes)`, `nodes.len()` wins over `factor`.** |
| `placement: PlacementStrategy` | — | `Standard` | `Standard`: every node that opens the channel advertises candidacy (`dataforts:replica-candidate:<channel id>`), and every node computes the **same** top-`factor` set from announced data only (colocation, `intent`, advertised storage; ties to the lower `NodeId`, never RTT, which differs by viewer). `Pinned(Vec<NodeId>)` is manual and known at once. `ColocationStrict` is `Standard` restricted to nodes already holding the chain named by `placement_metadata["colocate-with-strict"]`; validation rejects it without one. |
| `placement_metadata: BTreeMap<String, String>` | — | empty | Hints for `Standard` / `ColocationStrict`: `colocate-with` (prefer holders of that chain) and `colocate-with-strict` (require it), each a chain's **16 lowercase hex digit** origin hash (anything else is rejected: it could never match a `causal:` tag), and `intent`. Ignored by `Pinned`. Node `placementMetadata`, Python `replication_placement_metadata`, Go `PlacementMetadata`, C JSON `placement_metadata`. |
| `heartbeat_ms: u64` | `>= 100` | `500` | **Failure detection is `3 × heartbeat_ms`** (three-missed hysteresis) — so the default declares a silent leader dead in ~1.5 s. Don't go below 100 ms; heartbeat traffic starts dominating the channel's throughput. |
| `leader_pinned: Option<NodeId>` | — | `None` | `None` = the deterministic nearest-RTT election picks the lowest-RTT healthy replica (each node ranks itself first, so two may win at once; the one that hears a peer leader with a higher tail, or the same tail and a lower `NodeId`, concedes). `Some(node)` wins whenever it's in the set and healthy. If `placement = Pinned(set)`, the pinned leader **must** be in `set` or validation rejects; under `Standard` it applies only while `node` is in the resolved set. |
| `on_under_capacity: UnderCapacity` | — | `Withdraw` | See below. |
| `on_behind_retention: BehindRetention` | — | `Hold` | What a **persistent replica with events** does when the leader has trimmed the next ones. `Hold`: keep the log, get nothing more, count it in `behind_retention_total`. `Reset`: start again at the leader's first event; the old ones are set aside in `behind@<first>-<end>` in the channel's directory (one is kept). With a tasks or memories store on the channel, the store also takes over the leader's state; it must be open on both nodes. Never resets while quarantined. Node `onBehindRetention`, Python `replication_on_behind_retention`, Go `OnBehindRetention`, C JSON `on_behind_retention`: `"hold"` / `"reset"`. |
| `replication_budget_fraction: f32` | `(0.0, 1.0]` | `0.5` | Fraction of measured NIC peak that sync I/O may consume, as a token bucket. Leaders reject `SyncRequest` with a `Backpressure` NACK when the bucket empties; replicas back off and retry the same request. (The denominator is a 1 Gbps placeholder today — the proximity-graph throughput probe wires the real measured peak in a follow-up.) |
| `default_bandwidth_class` | — | `Foreground` | Per-channel default `BandwidthClass` stamped on emitted `SyncRequest`s. Receivers honor a per-request override in preference to this. |
| `background_fraction: f32` | `[0.0, 1.0)` | `0.3` | Admission gate: a `Background` request is admitted only when `available >= (1 - background_fraction) * capacity`. Hot channels set it low (more Foreground headroom); archival channels set it high. `1.0` is **rejected** — it would deny every Background request unconditionally. An anti-starvation hatch one-shot bypasses the gate after 60 s of starving regardless. |
| `quiet_when_idle: bool` | — | `false` | While every replica holds the leader's log and nothing changes, heartbeat every 20 intervals instead of every one; any change ends it at the next tick. **A failure while quiet is noticed after 20× the usual silence** (~30 s at the default), so use it for channels written once or rarely. Blob chunk channels always have it on. Node `quietWhenIdle`, Python `replication_quiet_when_idle`, Go `QuietWhenIdle`, C JSON `quiet_when_idle`. |
| `peer_sync_bytes_per_s: u64` | `>= 262_144` | `125_000_000` | The most catch-up data sent to one peer, for all channels with the same value together; channels with different values have separate allowances. Lower it for a slow link. Raising it helps many channels at once, not one: each still has its `replication_budget_fraction` of 1 Gbit/s. Node `peerSyncBytesPerS`, Python `replication_peer_sync_bytes_per_s`, Go `PeerSyncBytesPerS`, C JSON `peer_sync_bytes_per_s`. |

`validate()` runs the whole invariant set; call it before handing a config to `Redex` so a malformed one can't reach the coordinator.

**`UnderCapacity`** decides what a replica does when its local file rejects an append under disk pressure:

- **`Withdraw`** (default) — drop the replica role. The coordinator goes `Idle`, the `causal:<hex>` capability tag is withdrawn, and peers re-resolve to a healthy replica via `find_chain_holders`. Reads re-route automatically.
- **`EvictOldest`** — sweep retention to free space, keep the role, retry on the next chunk. **Requires `retention_max_*` on the same `RedexFileConfig`** — without retention caps the sweep is a no-op and the next apply fails again. This is the most common misconfiguration of the pair.

Either branch increments `under_capacity_total`, so the operator metric reflects every disk-pressure event regardless of policy.

### Lifecycle

`Idle` → (selected: in the pinned set at start, or in the set placement resolves, re-checked every heartbeat) → `Replica` (advertises `causal:<hex>`, starts a leader wait) → (no leader heard, or the leader silent, for `3 × heartbeat_ms`) → `Candidate` → `elect()` → `Leader` / back to `Replica`. A node that stops being selected goes back to `Idle` (`PlacementDeselected`, tag withdrawn). `close_file` returns it to `Idle` and unregisters the router. In the steady state the leader heartbeats, replicas observe its `tail_seq`, and a behind replica pulls with `SyncRequest` → `SyncResponse`.

**Placement converges at capability-announce speed.** Each node rate-limits its own capability announcements (`min_announce_interval`, 10 s by default), so a `Standard` set can take up to about two windows to form. A node whose resolved set has *fewer* than `factor` eligible replicas (advertised candidates that intent or colocation scoring excludes don't count) waits two windows before joining that short set: joining at once would make it the leader of a set of one beside another such leader, and their writes would diverge. A full set joins at once. Don't write until the leader has emerged (`leader_changes_total` on it, or the coordinator's role in Rust).

**There is no leader-election message on the wire.** Election is a deterministic function over each node's locally-known state (proximity-graph RTT, replica-set membership, `NodeId` ordering); what peers actually observe is the capability tag being announced or withdrawn by the resulting `transition_to`. That's why the replication subprotocol has no `LeaderElection` dispatch code.

### `SyncNack` — the four typed rejections and their retry policy

When a leader refuses a `SyncRequest` it answers with a typed code, and the replica's remediation differs per code. Don't collapse them into a generic retry:

| Code | Meaning | Replica does |
|---|---|---|
| `1` `NotLeader` | you asked the wrong node | re-resolve the leader via `Mesh::find_chain_holders`, retry |
| `2` `BadRange` | requested range no longer retained | trim local tail, retry from the leader's first available `seq` (this is what bumps `skip_ahead_total`) |
| `3` `Backpressure` | leader's bandwidth bucket is empty | exponential backoff, retry **the same** request |
| `4` `ChannelClosed` | the leader closed the channel | withdraw the replica role, emit the metric |

### Observability + failure modes

Per-channel counters via `ReplicationMetricsRegistry::snapshot().prometheus_text()`: `dataforts_replication_lag_seconds{channel,role}` (gauge), `..._sync_bytes_total`, `dataforts_leader_changes_total`, `..._under_capacity_total`, `..._skip_ahead_total`, `..._election_thrash_total`, `..._witness_withdrawals_total` (reserved for a future witness phase), and `..._announce_divergence_total`.

That last one is easy to miss and worth an alert: it bumps when a `* → Idle` transition's withdraw-chain call **fails after the state cell already flipped to `Idle`**. Until a retry lands, the mesh may still be advertising this node as a chain holder for a channel it no longer replicates — readers get routed to a node that will not serve them. The runtime retries a failed announce or withdraw every heartbeat (and a few times as it exits), so one bump is a blip; a counter that keeps climbing means the retries keep failing.

### Turning replication off

`Redex::disable_replication()` undoes `enable_replication`: every channel's runtime shuts down gracefully (withdrawing its candidacy and chain tag), the router comes off the mesh, and the `Redex` drops its `Arc<MeshNode>`. Open files stay open as local logs. The sync Rust call only schedules the shutdown; `disable_replication_and_wait().await` returns once the runtimes have released the mesh. The bindings all wait: `await redex.disableReplication()` (Node), `redex.disable_replication()` (Python, blocking), `net_redex_disable_replication` (C). `open_file` honors a channel's config only on its first open, so a channel that was open across a disable must be **closed and reopened** after re-enabling to replicate again.

The registry is bounded by `MAX_TRACKED_CHANNELS`; channels past the cap fold into a shared `__overflow__` bucket. If you see `__overflow__` in a scrape, per-channel attribution is already lost for some channels — that's a cardinality signal, not a channel name.

| Symptom | Likely cause | Move |
|---|---|---|
| `lag_seconds` climbing | leader's bandwidth budget exhausted, or the replica's mesh path is saturated | raise `replication_budget_fraction`; check the proximity-graph throughput probe |
| `leader_changes_total` bumping often | `heartbeat_ms` too aggressive for the link's RTT variance | raise `heartbeat_ms`, or `leader_pinned` |
| `under_capacity_total > 0` + a replica vanished | `Withdraw` fired | free disk, or switch to `EvictOldest` (**and add retention caps**) |
| `skip_ahead_total > 0` | replica fell past the leader's retained range | accept the loss or raise the leader's retention caps |
| `election_thrash_total` rising (> 1 per 30 s) | two replicas oscillating under flaky connectivity | investigate the proximity graph; the partition detector should fire if it's partition-shaped |

Per-channel introspection (current role, manual transition for recovery) is `Redex::replication_coordinator_for(channel_name)` → `Arc<ReplicationCoordinator>`.

### Limits and non-goals

- **One writer per channel.** The leader is the single writer; RedEX is append-only and monotonic on `seq`. Multi-writer topologies are out of scope — don't design around one.
- **The replication factor is a hard guarantee; individual replicas are best-effort under pressure**, falling back to their `UnderCapacity` policy when local storage saturates.
- **Skip-ahead leaves a gap.** When the leader has trimmed what a replica needs next, the replica goes on at the first event the leader still has. A replica in memory drops what it holds. A persistent one skips only while it holds no event, as a new one does; with events, `on_behind_retention` decides. A persistent file with a typed store on it moves only together with the store's state, which comes from the leader and needs `Reset`.
- **A replica that skipped claims nothing yet.** Until its first event is durable it reports tail 0, and leaves an election to a peer that has events.

For the wire codec and the full election rules, read `net/crates/net/src/adapter/net/redex/`.

---

## Common questions

**"Do I need RedEX if I'm using the Redis adapter?"** No — Redis handles its own persistence. RedEX is the alternative for "don't want to run Redis; want per-node files." The two surfaces aren't meant to layer.

**"How do I do exactly-once delivery?"** RedEX itself is at-least-once on replication; exactly-once is an application-level concern (idempotent operations + event-hash dedup at the consumer). The substrate doesn't claim exactly-once.

**"Can I rotate files manually?"** No log rotation in the substrate sense — retention knobs are the only built-in trim mechanism. If you need archive-and-truncate semantics (compress old segments off to S3), build it on top of `read_range` + `sweep_retention`.

**"What's the relationship to CortEX?"** CortEX is "RedEX tail + a fold function → in-memory state with a query API." `cortex.md` covers the full picture. For raw log access, stay in RedEX.

## Further reading

- [Durable Logs (RedEX)](https://ai2070.net/docs/guides/durable-logs)
- [Replication Configuration](https://ai2070.net/docs/reference/replication-config)
