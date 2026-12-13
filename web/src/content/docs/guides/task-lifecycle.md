---
title: Task Lifecycle and Workflows
description: A task in Net is a single-writer RedEX chain, and its state is the deterministic fold of the transitions written to it.
---

# Task Lifecycle and Workflows

A task lifecycle is a durable record of transitions for one unit of work. RedEX
stores the single-writer event chain; a deterministic fold derives the current
status from those events.

This surface records task state. It does not dispatch workers or make external
effects exactly once. The application still executes actions, manages leases or
idempotency where required, and records the resulting transition.

This is the layer that runs on top of a claim. The [gang-claim
scheduler](/docs/guides/gang-scheduler) decides _who_ holds a contended
resource; this decides what happens once it's held, and how that survives a
restart.

## The state machine

```rust
pub enum TaskStatus {
    Submitted, // created, not yet running
    Running,   // a step is executing
    Waiting,   // parked on a trigger or a claim it lost — will re-request
    Blocked,   // parked on an unmet dependency
    Done,      // terminal
    Failed,    // terminal
}
```

`Waiting` and `Blocked` are distinct on purpose, and the distinction is
operationally load-bearing. `Waiting` means _the task will retry by itself_ — it
lost a gang claim, or it's parked on a trigger that hasn't fired. `Blocked`
means _something else must finish first_. A queue full of `Waiting` tasks is a
contention problem; a queue full of `Blocked` tasks is a dependency problem, and
they want opposite responses from you.

TypeScript, Python and Go report the same six states as lowercase strings:
`submitted`, `running`, `waiting`, `blocked`, `done` and `failed`. TypeScript
and Python name that set `WorkflowTaskStatus`; Go carries it in the `Status`
field of `WorkflowTaskState`.

## Driving a task

Open an adapter over a RedEX chain and write transitions:

```rust
use net_sdk::cortex::{workflow::WorkflowAdapter, Redex};

let redex = Redex::new();
let wf = WorkflowAdapter::open(&redex, 0xABCD_EF01).await?;

wf.submit(1)?;                  // Submitted
wf.start(1)?;                   // Running
let seq = wf.complete(1)?;      // Done — terminal

// Transitions are appends; `wait_for_seq` waits for the fold to catch up.
wf.wait_for_seq(seq).await.ok();

let state = wf.get(1).expect("task present");
assert!(state.status.is_terminal());
```

```typescript
import { Redex, WorkflowAdapter } from '@net-mesh/sdk';

const redex = new Redex();
const wf = await WorkflowAdapter.open(redex, 0xabcd_ef01n);

wf.submit(1n);                  // submitted
wf.start(1n);                   // running
const seq = wf.complete(1n);    // done — terminal

// Transitions are appends; `waitForSeq` waits for the fold to catch up.
await wf.waitForSeq(seq);

const state = wf.get(1n);       // null if the task is unknown
console.assert(state?.status === 'done');
```

```python
from net_sdk.cortex import WorkflowAdapter
from net_sdk.redex import Redex

redex = Redex()
wf = WorkflowAdapter.open(redex, 0xABCD_EF01)

wf.submit(1)                    # submitted
wf.start(1)                     # running
seq = wf.complete(1)            # done — terminal

# Transitions are appends; `wait_for_seq` waits for the fold to catch up.
wf.wait_for_seq(seq)

state = wf.get(1)               # None if the task is unknown
assert state is not None and state.status == "done"
```

```go
redex := net.NewRedex("") // in-memory
wf, err := net.OpenWorkflow(redex, 0xABCD_EF01, false)
if err != nil {
    return err
}
defer wf.Free()

wf.Submit(1)                    // submitted
wf.Start(1)                     // running
seq, err := wf.Complete(1)      // done — terminal
if err != nil {
    return err
}

// Transitions are appends; `WaitForSeq` waits for the fold to catch up.
if err := wf.WaitForSeq(seq, 5000); err != nil {
    return err
}

state, err := wf.Get(1)         // nil state if the task is unknown
if err == nil && state != nil {
    fmt.Println(state.Status)   // "done"
}
```

Every transition returns the sequence number of the event it appended. That
number is the only handle you need for read-your-writes: waiting for it
(`wait_for_seq` in Rust and Python, `waitForSeq` in TypeScript, `WaitForSeq` in
Go) returns once the fold has applied at least that far. The Go call also takes
a timeout in milliseconds, where `0` waits indefinitely. The Python call blocks
the calling thread; it is not a coroutine.

The other transitions — `wait`, `block`, `fail` — mirror the enum (`Wait`,
`Block`, `Fail` in Go). There is no "update task" call, because there is no task
record to update.

## Restoring recorded state after restart

When the chain is stored durably, a restarted process can rebuild task status by
replaying it. A `Running` status means only that the transition was recorded; the
process must still reconcile any in-flight or external work before continuing.

Single-writer is the constraint that makes this safe. One writer per chain means
transitions are totally ordered without consensus, and the fold can't diverge
between readers. If you need multiple producers, they get multiple chains.

## Fan-out and fan-in

For map-reduce shapes, build a shard group, fan it out, and join. A group is a
set of shard task ids plus the id of the reduce task. The join submits the
reduce task itself once the shards allow it, and it is idempotent: a later call
reports that the reduce was already submitted.

```rust
use net_sdk::cortex::workflow::{
    fan_out, try_join_with, Join, JoinPolicy, ShardGroup,
};

// 16 shard ids derived from `parent_id`, plus the reduce task id.
let group = ShardGroup::derived(parent_id, 16, reduce_id);
fan_out(&wf, &group)?;

match try_join_with(&wf, &group, JoinPolicy::AllOrNothing)? {
    Join::Submitted(seq) => { /* reduce task submitted at `seq` */ }
    Join::AlreadySubmitted => { /* an earlier join submitted it */ }
    Join::Pending => { /* not yet */ }
    Join::Failed(shards) => { /* these failed — apply the disposition */ }
}
```

```typescript
import { ShardGroup } from '@net-mesh/sdk';

// Explicit shard ids, plus the reduce task id.
const group = new ShardGroup(shardIds, reduceId);
wf.fanOut(group);

const join = wf.tryJoin(group);
switch (join.kind) {
  case 'submitted': /* reduce task submitted at `join.seq` */ break;
  case 'already_submitted': /* an earlier join submitted it */ break;
  case 'pending': /* not yet */ break;
  case 'failed': /* `join.failed` lists the failed shards */ break;
}
```

```python
from net_sdk.cortex import ShardGroup

# Explicit shard ids, plus the reduce task id.
group = ShardGroup(shard_ids, reduce_id)
wf.fan_out(group)

join = wf.try_join(group)
if join.kind == "submitted":
    ...  # reduce task submitted at `join.seq`
elif join.kind == "already_submitted":
    ...  # an earlier join submitted it
elif join.kind == "pending":
    ...  # not yet
elif join.kind == "failed":
    ...  # `join.failed` lists the failed shards
```

```go
// Explicit shard ids, plus the reduce task id.
group, err := net.NewShardGroup(shardIDs, reduceID)
if err != nil {
    return err
}
defer group.Free()
if _, err := wf.FanOut(group); err != nil {
    return err
}

join, err := wf.TryJoin(group)
if err != nil {
    return err
}
switch join.Kind {
case "submitted": // reduce task submitted at `join.Seq`
case "already_submitted": // an earlier join submitted it
case "pending": // not yet
case "failed": // `join.Failed` lists the failed shards
}
```

The Rust SDK can derive the shard ids from a parent task id
(`ShardGroup::derived`, or `derive_shard_ids` on its own). A derived group
remembers its parent, and fanning it out links the shards under that parent so
deleting the parent deletes them. TypeScript, Python and Go build a group from
explicit ids only, with no parent.

In Rust, `JoinPolicy` is where you decide what "finished" means, and the default
is the strict one. TypeScript, Python and Go do not expose a policy; their join
always uses `AllOrNothing`.

- **`AllOrNothing`** (default) — reduce only when every shard is `Done`; any
  failure fails the join.
- **`BestEffort`** — reduce once every shard is terminal, success or not, and
  let the reducer inspect which succeeded. For embarrassingly-parallel work
  where partial results are usable.
- **`Threshold(n)`** — reduce once `n` shards are `Done`. It becomes
  `Failed` as soon as too many shards have failed for `n` to still be reachable,
  rather than hanging until a timeout.

A failed shard surfaces as a failed join (`Join::Failed` in Rust, a result of
kind `failed` elsewhere) rather than hanging the reduce. In Rust, apply the
disposition with `propagate_failure` (request cancellation of the shards that
are not done, then fail the parent) or `block_on_failure` (park the parent as
`Blocked` for intervention). Both act on the parent of a derived group. The
other bindings have no such helpers: request cancellation of the shards and
fail or block the owning task with the adapter's own transitions.

## Triggers

The trigger engine is a **pure, side-effect-free substrate**. You arm a trigger
against an action, drive it with events, and it hands back the actions that are
now satisfied — it starts nothing itself:

```rust
use net_sdk::cortex::workflow::{Action, Trigger, TriggerEngine, TriggerWorld};

let mut engine = TriggerEngine::new();
engine.arm(Trigger::AfterTask(1), Action::Submit(2)); // 2 depends on 1
engine.arm(Trigger::AtTick(5), Action::Submit(3));

// The world is the folded task state plus an explicit logical clock.
let state = wf.state();
let guard = state.read();
for action in engine.on_task_change(1, &TriggerWorld::new(&guard, now)) {
    // The caller applies it. The engine never runs anything.
}
for action in engine.on_tick(&TriggerWorld::new(&guard, now)) {
    // Time-based triggers fire here.
}
```

```typescript
import { TriggerEngine } from '@net-mesh/sdk';

const engine = new TriggerEngine(wf);
engine.armAfterTask(1n, { kind: 'submit', id: 2n }); // 2 depends on 1
engine.armAtTick(5n, { kind: 'submit', id: 3n });

for (const action of engine.onTaskChange(1n)) {
  // The caller applies it. The engine never runs anything.
}
for (const action of engine.onTick(now)) {
  // Time-based triggers fire here.
}
```

```python
from net_sdk.cortex import TriggerEngine

engine = TriggerEngine(wf)
engine.arm_after_task(1, "submit", 2)  # 2 depends on 1
engine.arm_at_tick(5, "submit", 3)

for action in engine.on_task_change(1):
    ...  # The caller applies it. The engine never runs anything.
for action in engine.on_tick(now):
    ...  # Time-based triggers fire here.
```

```go
engine, err := net.NewTriggerEngine(wf)
if err != nil {
    return err
}
defer engine.Free()
engine.ArmAfterTask(1, net.TriggerAction{Kind: "submit", ID: 2}) // 2 depends on 1
engine.ArmAtTick(5, net.TriggerAction{Kind: "submit", ID: 3})

fired, err := engine.OnTaskChange(1, now)
if err != nil {
    return err
}
for _, action := range fired {
    _ = action // The caller applies it. The engine never runs anything.
}
due, err := engine.OnTick(now)
if err != nil {
    return err
}
for _, action := range due {
    _ = action // Time-based triggers fire here.
}
```

In Rust the engine is standalone, and each call takes a `TriggerWorld` built
from the adapter's state and the current tick. In TypeScript, Python and Go the
engine is bound to one adapter and reads its state itself, and an action is a
kind (`submit` or `start`) plus a task id. A trigger fires once and is then
disarmed. The tick is a logical clock that the caller supplies; the engine never
reads the wall clock.

The engine returns actions rather than performing them. The caller decides how to
start work, acquire a resource, invoke another system, retry, deduplicate, and
record the result.

## What the lifecycle does not provide

- worker dispatch or process supervision;
- distributed locking beyond a separately acquired claim or lease;
- idempotency for an external side effect;
- compensation after a partial effect;
- reconciliation with an external system of record.

Use the lifecycle to make those decisions and their outcomes visible, not as a
substitute for executing them.

## Naming collision worth knowing

The cortex module has a _separate_ `Task` / `TaskStatus` pair in its tasks
model. In Rust, the workflow lifecycle types live under `cortex::workflow::`
specifically to avoid colliding with them. If a `TaskStatus` doesn't have the
variants above, you've imported the other one. TypeScript and Python avoid the
collision by name instead: `TaskStatus` is the tasks-model status, and the
lifecycle status is `WorkflowTaskStatus`.

## Where to go next

- [Gang-claim scheduler](/docs/guides/gang-scheduler) — claiming the resource a
  task runs on.
- [Durable logs (RedEX)](/docs/guides/durable-logs) — the chain underneath.
- [Folded state (CortEX)](/docs/guides/cortex-folds) — how a fold turns a log
  into state.
- [Recover a failed workflow](/docs/guides/recover-failed-workflow) — the
  operational side.
