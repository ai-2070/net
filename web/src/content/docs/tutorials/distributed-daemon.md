---
title: Daemon With Failover
description: A worked design for a stateful daemon with an active member, standby state, promotion, and replay after provider loss.
---

# Stateful daemon with a standby

This worked example shows the pieces of a stateful daemon running in a standby
group: active processing, standby snapshots, failure handling, promotion, and
buffer replay. The snippets focus on the API and state transitions; a deployment
still needs complete node configuration, identities, routing, and observability.

The daemon we'll build is a small one — it tracks running tasks and emits state-change events as tasks transition through their lifecycle — but the pattern is the same one you'd use for any stateful work that needs fault tolerance: long-running ML inference, transaction processors, simulation engines, control planes.

## The shape

```text title="What you are building"
┌──────────────────────────────────────────────────────┐
│               StandbyGroup (3 members)               │
│                                                      │
│  ┌──────────────┐  ┌──────────────┐ ┌──────────────┐ │
│  │   Active     │  │   Standby    │ │   Standby    │ │
│  │  (node A)    │→ │  (node B)    │ │  (node C)    │ │
│  │              │  │              │ │              │ │
│  │  Processing  │  │  Synced to   │ │  Synced to   │ │
│  │  events      │  │  seq=100,    │ │  seq=100,    │ │
│  │  at seq=103  │  │  idle        │ │  idle        │ │
│  └──────┬───────┘  └──────────────┘ └──────────────┘ │
│         │                                            │
│         │  Events buffered for replay on promotion   │
│         ▼                                            │
│  ┌─────────────────────────────────────────────────┐ │
│  │  Event buffer: [101, 102, 103, ...]             │ │
│  └─────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────┘
```

The active processes events. The standbys hold state synced to the last snapshot. The group buffers events the active has processed since the last sync. When the active dies, the standby with the highest sync point promotes, replays the buffered events, and continues.

## The daemon

A daemon implements `MeshDaemon` against your own state: a trait in Rust, an
interface in TypeScript and Go, a protocol in Python. Here's a daemon that tracks
tasks. Its commands arrive as JSON, such as
`{"op":"start","task_id":1,"worker":"worker-1"}`:

```rust
use std::collections::HashMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use net_sdk::capabilities::CapabilityFilter;
use net_sdk::compute::{CausalEvent, CoreDaemonError, MeshDaemon};

#[derive(Default)]
struct TaskTracker {
    tasks: HashMap<u64, TaskState>,
}

#[derive(Serialize, Deserialize)]
enum TaskState {
    Pending,
    Running { worker: String },
    Done { ok: bool },
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum TaskCommand {
    Create { task_id: u64 },
    Start { task_id: u64, worker: String },
    Finish { task_id: u64, ok: bool },
}

impl MeshDaemon for TaskTracker {
    fn name(&self) -> &str { "task-tracker" }

    fn requirements(&self) -> CapabilityFilter {
        CapabilityFilter::default()
    }

    fn process(&mut self, event: &CausalEvent) -> Result<Vec<Bytes>, CoreDaemonError> {
        let bad = |e: serde_json::Error| CoreDaemonError::ProcessFailed(e.to_string());
        let cmd: TaskCommand = serde_json::from_slice(&event.payload).map_err(bad)?;
        let (task_id, state) = match cmd {
            TaskCommand::Create { task_id } => (task_id, TaskState::Pending),
            TaskCommand::Start { task_id, worker } => {
                (task_id, TaskState::Running { worker })
            }
            TaskCommand::Finish { task_id, ok } => (task_id, TaskState::Done { ok }),
        };
        // The output is the state-change event: the task and its new state.
        let out = serde_json::to_vec(&(task_id, &state)).map_err(bad)?;
        self.tasks.insert(task_id, state);
        Ok(vec![Bytes::from(out)])
    }

    fn is_stateful(&self) -> bool { true }

    fn snapshot(&self) -> Option<Bytes> {
        serde_json::to_vec(&self.tasks).ok().map(Bytes::from)
    }

    fn restore(&mut self, state: Bytes) -> Result<(), CoreDaemonError> {
        self.tasks = serde_json::from_slice(&state)
            .map_err(|e| CoreDaemonError::RestoreFailed(e.to_string()))?;
        Ok(())
    }
}
```

```typescript
import type { CausalEvent, MeshDaemon } from '@net-mesh/sdk';

type TaskState = { state: string; worker?: string; ok?: boolean };

class TaskTracker implements MeshDaemon {
  readonly name = 'task-tracker';
  private tasks = new Map<number, TaskState>();

  process(event: CausalEvent): Buffer[] {
    const cmd = JSON.parse(event.payload.toString());
    const state: TaskState =
      cmd.op === 'create' ? { state: 'pending' }
      : cmd.op === 'start' ? { state: 'running', worker: cmd.worker }
      : { state: 'done', ok: cmd.ok };
    this.tasks.set(cmd.task_id, state);
    // The output is the state-change event: the task and its new state.
    return [Buffer.from(JSON.stringify([cmd.task_id, state]))];
  }

  snapshot(): Buffer {
    return Buffer.from(JSON.stringify([...this.tasks]));
  }

  restore(state: Buffer): void {
    this.tasks = new Map(JSON.parse(state.toString()));
  }
}
```

```python
import json

from net_sdk.compute import CausalEvent


class TaskTracker:
    def __init__(self) -> None:
        self.tasks: dict[int, dict] = {}

    def process(self, event: CausalEvent) -> list[bytes]:
        cmd = json.loads(event.payload)
        if cmd["op"] == "create":
            state = {"state": "pending"}
        elif cmd["op"] == "start":
            state = {"state": "running", "worker": cmd["worker"]}
        else:
            state = {"state": "done", "ok": cmd["ok"]}
        self.tasks[cmd["task_id"]] = state
        # The output is the state-change event: the task and its new state.
        return [json.dumps([cmd["task_id"], state]).encode()]

    def snapshot(self) -> bytes:
        return json.dumps(list(self.tasks.items())).encode()

    def restore(self, state: bytes) -> None:
        self.tasks = dict(json.loads(state))
```

```go
import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"

	net "github.com/ai-2070/net/go"
)

type TaskState struct {
	State  string `json:"state"`
	Worker string `json:"worker,omitempty"`
	OK     bool   `json:"ok,omitempty"`
}

type TaskCommand struct {
	Op     string `json:"op"`
	TaskID uint64 `json:"task_id"`
	Worker string `json:"worker"`
	OK     bool   `json:"ok"`
}

type TaskTracker struct {
	Tasks map[uint64]TaskState
}

func (d *TaskTracker) Process(event net.CausalEvent) ([][]byte, error) {
	var cmd TaskCommand
	if err := json.Unmarshal(event.Payload, &cmd); err != nil {
		return nil, err
	}
	state := TaskState{State: "done", OK: cmd.OK}
	switch cmd.Op {
	case "create":
		state = TaskState{State: "pending"}
	case "start":
		state = TaskState{State: "running", Worker: cmd.Worker}
	}
	d.Tasks[cmd.TaskID] = state
	// The output is the state-change event: the task and its new state.
	out, err := json.Marshal([]any{cmd.TaskID, state})
	return [][]byte{out}, err
}

func (d *TaskTracker) Snapshot() ([]byte, error) { return json.Marshal(d.Tasks) }

func (d *TaskTracker) Restore(state []byte) error {
	d.Tasks = map[uint64]TaskState{}
	return json.Unmarshal(state, &d.Tasks)
}
```

A few things worth noting (Go spells the methods `Process`, `Snapshot` and
`Restore`):

- The daemon is small. The hard parts (causal-chain tracking, output framing, snapshot transport) are the runtime's job.
- `process` is synchronous and fast. If you need to do heavy work, dispatch it to a background task and have the daemon consume the result on a later event.
- `snapshot` and `restore` are what the group runs on every sync: `snapshot` on the active, `restore` on each standby. A daemon without them is stateless, and a standby group refuses to sync it. In Rust, a stateful daemon also returns `true` from `is_stateful`.

## Building the standby group

Register the daemon's factory under a kind, start the runtime, and spawn a
`StandbyGroup` of that kind with one active and N−1 standbys:

```rust
use net_sdk::compute::{DaemonHostConfig, DaemonRuntime};
use net_sdk::groups::{StandbyGroup, StandbyGroupConfig};

// `mesh` is the node's `Arc<Mesh>`.
let rt = DaemonRuntime::new(mesh);
rt.register_factory("task-tracker", || Box::new(TaskTracker::default()))?;
rt.start().await?;

let group = StandbyGroup::spawn(&rt, "task-tracker", StandbyGroupConfig {
    member_count: 3,
    group_seed: [0xAB; 32],
    host_config: DaemonHostConfig::default(),
})?;
```

```typescript
import { DaemonRuntime, StandbyGroup } from '@net-mesh/sdk';

// `mesh` is the node's MeshNode.
const rt = DaemonRuntime.create(mesh);
rt.registerFactory('task-tracker', () => new TaskTracker());
await rt.start();

const group = await StandbyGroup.spawn(rt, 'task-tracker', {
  memberCount: 3,
  groupSeed: Buffer.alloc(32, 0xab),
});
```

```python
from net_sdk.compute import DaemonRuntime
from net_sdk.groups import StandbyGroup

# `node` is the node's MeshNode.
rt = DaemonRuntime(node)
rt.register_factory("task-tracker", TaskTracker)
rt.start()

group = StandbyGroup.spawn(rt, "task-tracker", 3, b"\xab" * 32)
```

```go
// `mesh` is the node's *net.MeshNode.
rt, err := net.NewDaemonRuntime(mesh)
if err != nil {
	log.Fatal(err)
}
err = rt.RegisterFactoryFunc("task-tracker", func() net.MeshDaemon {
	return &TaskTracker{Tasks: map[uint64]TaskState{}}
})
if err != nil {
	log.Fatal(err)
}
if err := rt.Start(); err != nil {
	log.Fatal(err)
}

group, err := net.NewStandbyGroup(rt, "task-tracker", net.StandbyGroupConfig{
	MemberCount: 3,
	GroupSeed:   bytes.Repeat([]byte{0xab}, 32),
})
if err != nil {
	log.Fatal(err)
}
```

The runtime calls the kind's factory once per member to construct a fresh daemon instance. Each member gets its own deterministic keypair derived from the group seed and its index, so a standby that is re-placed after a failure comes back with the same identity. Promotion does change which identity is active: the promoted standby keeps its own `origin_hash`, so producers read the group's active origin before each delivery rather than caching it.

Placement gives each member its own node, chosen from the nodes in the capability index that can run the daemon. For three members the node needs two peers that have announced capabilities; with fewer, spawn fails with a placement error. Every member is hosted by the runtime that spawned the group. The node assigned to each member is the record that failure handling acts on; the group does not move daemons between processes.

## What happens when the active fails

The group does not watch the mesh's failure detector itself. Your application
decides that the active's node is gone, from failure-detector events, missed
heartbeats, or an operator, and tells the group. `promote` then picks the most
caught-up standby that the replay log can still bring up to date:

```rust
let new_active = group.promote()?;
println!("active member is now {new_active:#x}");
```

```typescript
const newActive = await group.promote();
console.log(`active member is now ${newActive.toString(16)}`);
```

```python
new_active = group.promote()
print(f"active member is now {new_active:#x}")
```

```go
newActive, err := group.Promote()
if err != nil {
	log.Fatal(err)
}
fmt.Printf("active member is now %#x\n", newActive)
```

Rust, TypeScript and Python also have `on_node_failure(node_id)`
(`onNodeFailure` in TypeScript). Given a failed node's id, it promotes only if
the active was on that node, and re-places any standby that was. Go's
`StandbyGroup` has no `OnNodeFailure`; call `Promote` when the active's node
fails.

A re-placed standby does not restore failover capacity by itself. It starts
empty, and the group will not promote it until a `sync_standbys` has copied the
active's state onto it, so sync after a re-placement and not only on your usual
cadence.

Promotion is three steps:

1. **Start from the last snapshot.** The promoting standby already holds the state from the last sync; nothing is fetched at promotion time.
2. **Replay the buffered events.** The group keeps a log of the inputs the active accepted. The promoting standby replays the ones after its last sync, in strict order. If a replay fails, the group marks that standby as needing a sync and tries the next one.
3. **Activate.** The standby takes the active role, the old active is marked unhealthy and demoted, and the call returns the new active's `origin_hash`. A delivery to the old origin now fails, so producers move to the new one.

During promotion, callers may see delayed or failed operations until failure
detection, replay, and routing convergence complete. Recovery depends on an
eligible standby, available snapshot and buffered history, and successful
promotion.

## Driving the demonstration

To actually see this work end to end, you need the node hosting the group, peers for placement, a producer of task commands, and a way to watch the state. The producer delivers each command to the current active, prints the state-change events the daemon returns, and then syncs the standbys:

```rust
use bytes::Bytes;
use net_sdk::compute::CausalLink;

const PRODUCER: u64 = 0xFEED;

let commands = [
    r#"{"op":"create","task_id":1}"#,
    r#"{"op":"start","task_id":1,"worker":"worker-1"}"#,
    r#"{"op":"finish","task_id":1,"ok":true}"#,
];
for (i, cmd) in commands.into_iter().enumerate() {
    let event = CausalEvent {
        link: CausalLink {
            origin_hash: PRODUCER,
            horizon_encoded: 0,
            sequence: i as u64 + 1,
            parent_hash: 0,
        },
        payload: Bytes::from_static(cmd.as_bytes()),
        received_at: 0,
    };
    // Always deliver to the current active; other members refuse inputs.
    for out in rt.deliver(group.active_origin(), &event)? {
        println!("{}", String::from_utf8_lossy(&out.payload));
    }
}

// Push a snapshot to every standby; later inputs wait in the replay log.
group.sync_standbys()?;
```

```typescript
const PRODUCER = 0xfeedn;

const commands = [
  { op: 'create', task_id: 1 },
  { op: 'start', task_id: 1, worker: 'worker-1' },
  { op: 'finish', task_id: 1, ok: true },
];
let sequence = 0n;
for (const cmd of commands) {
  sequence += 1n;
  const payload = Buffer.from(JSON.stringify(cmd));
  const event = { originHash: PRODUCER, sequence, payload };
  // Always deliver to the current active; other members refuse inputs.
  for (const out of await rt.deliver(group.activeOrigin, event)) {
    console.log(out.toString());
  }
}

// Push a snapshot to every standby; later inputs wait in the replay log.
await group.sync();
```

```python
PRODUCER = 0xFEED

commands = [
    {"op": "create", "task_id": 1},
    {"op": "start", "task_id": 1, "worker": "worker-1"},
    {"op": "finish", "task_id": 1, "ok": True},
]
for seq, cmd in enumerate(commands, start=1):
    event = CausalEvent(PRODUCER, seq, json.dumps(cmd).encode())
    # Always deliver to the current active; other members refuse inputs.
    for out in rt.deliver(group.active_origin, event):
        print(out.decode())

# Push a snapshot to every standby; later inputs wait in the replay log.
group.sync_standbys()
```

```go
const producer uint64 = 0xFEED

commands := []string{
	`{"op":"create","task_id":1}`,
	`{"op":"start","task_id":1,"worker":"worker-1"}`,
	`{"op":"finish","task_id":1,"ok":true}`,
}
for i, cmd := range commands {
	event := net.CausalEvent{
		OriginHash: producer,
		Sequence:   uint64(i + 1),
		Payload:    []byte(cmd),
	}
	// Always deliver to the current active; other members refuse inputs.
	outs, err := rt.Deliver(group.ActiveOrigin(), event)
	if err != nil {
		log.Fatal(err)
	}
	for _, out := range outs {
		fmt.Println(string(out))
	}
}

// Push a snapshot to every standby; later inputs wait in the replay log.
if _, err := group.SyncStandbys(); err != nil {
	log.Fatal(err)
}
```

To watch the group, read each member's role and the size of the replay log:

```rust
for i in 0..group.member_count() {
    println!("member {i}: {:?}", group.member_role(i));
}
println!("{} inputs held for replay", group.buffered_event_count());
```

```typescript
for (let i = 0; i < group.memberCount; i++) {
  console.log(`member ${i}: ${group.memberRole(i)}`);
}
console.log(`${group.bufferedEventCount} inputs held for replay`);
```

```python
for i in range(group.member_count):
    print(f"member {i}: {group.member_role(i)}")
print(f"{group.buffered_event_count} inputs held for replay")
```

```go
for i := 0; i < group.MemberCount(); i++ {
	fmt.Printf("member %d: %s\n", i, group.MemberRole(uint8(i)))
}
fmt.Printf("%d inputs held for replay\n", group.BufferedEventCount())
```

In a complete demonstration, deliver a few more commands after the sync, promote,
and observe:

- a delivery to the old active's origin fails;
- the group reports a different active member;
- the next state-change events continue from the promoted member's state, which
  includes the inputs delivered after the last sync.

Measure interruption and retained-event coverage under your actual heartbeat,
snapshot, buffer, storage, and network settings. The snippets alone do not
establish a recovery-time or zero-loss guarantee.

## Tuning the trade-off

Standby groups are not free. Each standby costs you memory for the snapshot but does no compute. The trade-offs are:

- **More standbys** = higher availability (more nodes to lose before the group dies) but more memory and more sync bandwidth.
- **Faster sync cadence** = smaller replay gap on promotion (less time spent recovering) but more snapshot bandwidth. The replay log holds at most 65,536 inputs or 64 MiB; a standby whose last sync is older than the log's oldest input can't be promoted until it syncs again.
- **Faster heartbeat** = faster failover (shorter detection window) but more wire traffic.

The shown values are starting points, not a universal recovery profile. Test
heartbeat, snapshot cadence, buffer capacity, and promotion behavior against the
workload's recovery objective.

## What this gets you

The model is composable. A standby group of stateful daemons can run on a fleet where most nodes are also doing other work — the daemon doesn't take a node out of the rotation, it just shares it. Multiple standby groups can run on the same fleet without coordinating with each other. The daemon registry is local to each runtime; groups share only the capability index their placement reads.

The standby group supplies member identities, snapshot sync, the replay log, and
promotion for an active-passive design. The application and operator remain
responsible for failure detection, durable event ownership, effect
reconciliation, capacity, provisioning, and recovery testing.
