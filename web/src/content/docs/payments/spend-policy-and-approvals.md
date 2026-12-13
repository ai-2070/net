---
title: "Spend Policy & Approvals"
description: The model requests an invocation; it does not decide whether to spend.
---

# Spend policy & approvals

The model requests an invocation; it does not decide whether to spend. That
decision lives in a **spend policy engine** that runs caller-side, in shared
policy state, before anything leaves. Approvals render in the agent's UX, but the
verdict is policy, not prompt.

## The policy engine decides, not the model

Every paid invocation clears the spend policy first. The engine returns one of
three structured outcomes:

- **allowed** — policy admits the spend silently (and the per-day counter has
  already reserved it);
- **requires payment approval** — policy wants a human: a pending approval record
  is written to the shared store, and the caller surfaces the quote + reason +
  how to approve;
- **denied** — policy refuses outright (no approval path — e.g. a network that
  isn't enabled).

## Budgets

Limits are per `(network, asset)`, in atomic units of the allowed asset:

- **`max_per_call`** — require approval above this single-call amount;
- **`max_per_day`** — require approval once the per-day total would exceed this;
- **`allowed_networks` / `allowed_assets`** — the enablement allowlist.

### Setting a cap

The engine is constructed against a store path and a profile, and `configure`
takes the write under the store's lock:

```rust
use net_payments::core::units::AtomicAmount;
use net_payments::policy::spend::{SpendPolicyEngine, SpendProfile};

let policy = SpendPolicyEngine::new(&spend_path, SpendProfile::Production);
policy
    .configure(|defaults, _| {
        defaults.max_per_call = Some(AtomicAmount::from_u128(1000));
    })
    .await?;
```

Amounts are `AtomicAmount` — atomic units of the asset, never a float. The
profile is the fail-closed switch: `SpendProfile::Production` makes even mock
spends require approval, `SpendProfile::DevTest` auto-allows the mock network
under the limits. Neither profile lets a real network spend unless it's listed
in `allowed_networks`.

Editing limits is a Rust call. TypeScript and Python have no `configure`: they
enforce whatever limits are already in the store. They name the same store and
profile when they construct the capability gateway, with the profile as the
string `production` (the default) or `dev_test` (`dev-test` and `devtest` are
accepted aliases). Both bindings parse it with `SpendProfile::parse`, so any
string it rejects is a construction error rather than a silent fallback, and so
is a profile without a store path.

```typescript
import { createCapabilityGateway } from '@net-mesh/sdk';

const gateway = createCapabilityGateway(node, {
  paymentPolicyPath: spendPath,
  paymentProfile: 'production',
});
```

```python
from net_sdk.payments import create_capability_gateway

gateway = create_capability_gateway(
    node,
    payment_policy_path=spend_path,
    payment_profile="production",
)
```

Go has no payments surface.

### Approving a held quote

When policy returns `RequiresPaymentApproval` (the gateway's `invoke` result
carries it as the status `requires_payment_approval`, with the `quote_id`),
nothing has been spent and the pending record carries the quote's canonical
bytes. Approval is an **operator-only** verb, deliberately reachable from a
different surface than the flow that asked for it:

```rust
let policy = SpendPolicyEngine::new(&spend_path, SpendProfile::Production);
let approved: bool = policy.approve(&quote_id).await?;
```

```typescript
// `gateway` is built with paymentPolicyPath, as above.
const res = JSON.parse(await gateway.approvePayment(quoteId));
const approved: boolean = res.status === 'ok' && res.changed;
```

```python
import json

# `gateway` is built with payment_policy_path, as above.
res = json.loads(gateway.approve_payment(quote_id))
approved = res["status"] == "ok" and res["changed"]
```

The result says whether a pending record moved to approved. Approving a quote
id that has no pending record changes nothing and creates nothing. In
TypeScript and Python the verb returns a JSON string and does not throw for a
policy outcome: a gateway built without a store path answers with the status
`no_payment_policy`.

Re-running the flow after approval redeems the exact quote the human saw.
Approving quote _X_ never authorizes a later quote _Y_, so a caller cannot get
an approval for a cheap quote and spend it on an expensive one.

The per-day counter is a **lock-held read-modify-write** on the shared store:
coarse and correct beats clever and racy, so two processes hammering the cap can
never overspend.

### What the store does, and doesn't, write

A decision that changes nothing durable **skips the write entirely**. Load,
decision, and conditional save all stay under the same advisory lock, so the
check-and-set is still atomic and at-most-once behavior is unchanged — only the
serialize-fsync-rename is skipped.

This is a security property, not a micro-optimization. Every redemption _denial_
used to pay a full durable write, which meant a caller spraying quote ids could
force one global-lock acquisition plus one fsync per attempt and collapse
throughput. Denials are cheap now, and if you extend the engine, keep them that
way: a durable write on a read-only branch is a denial-of-service regression.

Two edges are worth knowing if you touch this code. A nominally "clean" denial is
still dirty when housekeeping pruned an expired counter inside the same
transaction. And re-requesting approval for a quote that already has an identical
pending record changes nothing, so it stays clean. Completion, claim release, and
billing republish are separate calls and remain unconditional.

### Don't promise throughput from logical independence

Contention benchmarks put the atomic accounting unit at the
`(day, network, asset)` counter row — distinct capabilities sharing one counter
contend, different assets share nothing, and approvals are a separate
quote-keyed state machine.

But logically independent traffic currently benchmarks _identically_ to maximum
same-counter contention. The coupling is the global file lock, not accounting
authority. Sharding by asset or capability buys nothing today, so don't design
around per-capability parallelism until the store backend changes.

## Fail-closed by default

- **Real networks deny by default.** A real network spends only when explicitly
  listed in `allowed_networks`; an empty allowlist enables nothing real, and no
  profile, flag, or approval bypasses network enablement.
- **Mock auto-allows only under a dev/test profile** (or an explicit unsafe
  flag). In the production profile, every mock spend still needs an approval — so
  demos don't train the policy path wrong.

## The approval surface (operator, not model)

Approval mirrors the consent split. The engine (model-reachable) writes only a
**pending** record when it returns _requires payment approval_. Moving a record
to **approved** is an **operator-only** verb — the model must not approve its own
future spending. Approval of quote _X_ authorizes _X_, never a later quote _Y_
(the pending record carries the quote's canonical bytes).

There are four operator verbs. In Rust they are `approve`, `reject`, `pending`
and `spent_today` on `SpendPolicyEngine`. In TypeScript they are
`approvePayment`, `rejectPayment`, `pendingPayments` and `spentToday` on the
capability gateway, and in Python `approve_payment`, `reject_payment`,
`pending_payments` and `spent_today`. All of them open the same shared store.
Listing what is waiting and refusing one of them:

```rust
let waiting: Vec<String> = policy.pending().await?;
let removed: bool = policy.reject(&quote_id).await?;
```

```typescript
const waiting: string[] = JSON.parse(await gateway.pendingPayments()).pending;
const removed: boolean = JSON.parse(await gateway.rejectPayment(quoteId)).changed;
```

```python
import json

waiting = json.loads(gateway.pending_payments())["pending"]
removed = json.loads(gateway.reject_payment(quote_id))["changed"]
```

Rejecting removes the record, so a rejected quote is no longer pending and no
longer approved.
