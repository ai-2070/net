---
title: Recover a failed workflow
description: "Use typed failure outcomes, retry contracts, provider selection, and task state without guessing whether an external effect occurred."
---

# Recover a failed workflow

Recovery starts by identifying what failed and whether the operation may already
have produced an external effect. A transport error, provider rejection, handler
failure, and unknown outcome require different responses.

nRPC exposes typed failures such as unavailable provider, deadline exceeded,
cancellation, and handler error. The application combines that result with the
capability's idempotency and verification contract before retrying or selecting
another provider.

## Retry a known transient failure

```rust
use std::time::{Duration, Instant};
use net_sdk::mesh_rpc::{CallOptions, CallOptionsTyped};
use net_sdk::mesh_rpc_resilience::RetryPolicy;

let resp: SummarizeResp = caller.call_typed_with_retry(
    provider_node_id,
    "summarize",
    &req,
    CallOptionsTyped {
        raw: CallOptions {
            deadline: Some(Instant::now() + Duration::from_millis(500)),
            ..Default::default()
        },
        ..Default::default()
    },
    &RetryPolicy::default(),
).await?;
```

```typescript
import { RetryPolicy } from '@net-mesh/core/mesh_rpc';

const rpc = node.rpc();
const resp = await rpc.callWithRetry<SummarizeReq, SummarizeResp>(
  providerNodeId,
  'summarize',
  req,
  { deadlineMs: 500 },
  new RetryPolicy(),
);
```

```python
from net.mesh_rpc import RetryPolicy

rpc = node.rpc()
resp = rpc.call_with_retry(
    provider_node_id,
    "summarize",
    req,
    RetryPolicy(),
    {"deadline_ms": 500},
)
```

In Rust the resilience helpers are methods on the `Mesh` node (`caller` above). In
TypeScript and Python they are methods on the typed RPC handle that `node.rpc()`
returns, and the policy classes come from the binding package
(`@net-mesh/core/mesh_rpc`, `net.mesh_rpc`), not from the SDK package. The argument
order differs: TypeScript takes the call options before the policy, Python takes the
policy before the options. The Go binding has no retry, hedge, or circuit-breaker
helper; a Go caller writes that loop itself around `TypedCall` or `TypedCallService`.

The deadline also behaves differently. Rust's `deadline` is an absolute instant that
does not advance between attempts, so every attempt shares the one deadline. It
does not bound the backoff sleeps, though: an attempt that starts after the instant
fails at once, so the whole sequence can run as long as the deadline plus the sum
of the backoffs. The
TypeScript `deadlineMs` and Python `deadline_ms` options are relative, and each
attempt starts a new window.

`RetryPolicy` applies bounded attempts and backoff to failures classified as
retryable. It does not make an operation idempotent. For calls that can change an
external system, supply an idempotency key or reconcile an unknown outcome before
trying again.

## Hedge only when duplicate execution is acceptable

A hedged call starts a second provider after a delay and takes the first successful
result:

```rust
use net_sdk::mesh_rpc::CallOptionsTyped;
use net_sdk::mesh_rpc_resilience::HedgePolicy;

let resp: SummarizeResp = caller.call_service_typed_with_hedge(
    "summarize",
    &req,
    CallOptionsTyped::default(),
    &HedgePolicy::default(),
).await?;
```

```typescript
import { HedgePolicy } from '@net-mesh/core/mesh_rpc';

const resp = await rpc.callWithHedgeTo<SummarizeReq, SummarizeResp>(
  [primaryNodeId, standbyNodeId],
  'summarize',
  req,
  { deadlineMs: 500 },
  new HedgePolicy(),
);
```

```python
from net.mesh_rpc import HedgePolicy

resp = rpc.call_with_hedge_to(
    [primary_node_id, standby_node_id],
    "summarize",
    req,
    HedgePolicy(),
    {"deadline_ms": 500},
)
```

Rust picks the hedge candidates from the providers announced for the service.
TypeScript and Python hedge only across a list of node IDs that the caller supplies;
the first entry is the primary. In those two bindings the call returns after every
attempt it started has settled, so give each attempt a deadline.

Use hedging for read-only or explicitly deduplicated operations. Do not hedge an
unprotected payment, order, device mutation, or other effect that may execute twice.

## Stop sending work to an unhealthy provider

A long-lived `CircuitBreaker` opens after repeated failures and rejects new calls
to that target during a cooldown:

```rust
use net_sdk::mesh_rpc_resilience::{CircuitBreaker, CircuitBreakerConfig};

let breaker = CircuitBreaker::new(CircuitBreakerConfig::default());
```

```typescript
import { CircuitBreaker } from '@net-mesh/core/mesh_rpc';

const breaker = new CircuitBreaker();
```

```python
from net.mesh_rpc import CircuitBreaker

breaker = CircuitBreaker()
```

Wrap each call to that target in `breaker.call(...)`. While the breaker is open the
call is rejected without running: Rust returns `BreakerError::Open`, and TypeScript
and Python raise `BreakerOpenError`.

The breaker limits repeated waits and load against a failing provider. It does not
verify whether prior calls took effect.

## Select another provider

A substitutable capability may have several providers. Calling by service name
allows the mesh to choose among the providers currently announced for that service:

```rust
let resp: SummarizeResp = caller
    .call_service_typed("summarize", &req, CallOptionsTyped::default())
    .await?;
```

```typescript
const resp = await rpc.callService<SummarizeReq, SummarizeResp>('summarize', req);
```

```python
resp = rpc.call_service("summarize", req)
```

```go
resp, err := net.TypedCallService[SummarizeReq, SummarizeResp](
    ctx, rpc, "summarize", req,
)
```

Calling a pinned node ID intentionally bypasses that selection. The end-to-end
failover path is exercised in
`adapters/mcp/tests/serve_end_to_end.rs` by
`invoke_fails_over_when_the_primary_provider_goes_down`.

Provider failover is safe only when another provider is authorized and capable of
continuing the same operation. Stateful work may require a durable task record,
lease, or artifact handoff rather than a fresh call.

## Recover multi-step work from task state

For staged or long-running work, publish each transition through the task lifecycle
rather than reconstructing it from logs:

```text
accepted
running
artifact_written
provider_lost
rescheduled
verified
```

The event trail shows which stage completed, which provider owned it, and which
artifacts already exist. Recovery can then continue from known state instead of
repeating the whole workflow.

See [Task lifecycle](/docs/guides/task-lifecycle) and
[Submitted is not completed](/docs/guides/submitted-is-not-completed).
