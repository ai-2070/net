---
title: Agent-to-Agent Task Handoff
description: One agent hands a long job to another that doesn't share its memory, keeps working, and can cancel mid-run — with the other side demonstrably stopping.
---

# Agent-to-Agent Task Handoff

Discovery and invocation cover "call a capability and get an answer." A2A
covers something else: **one agent hands a long job to a different agent, keeps
working, and can cancel it mid-run — with the other side demonstrably
stopping.**

The distinction that decides whether you want this:

| You want | Use |
|---|---|
| A short call whose answer you need before continuing | [Discover and invoke](/docs/guides/discover-and-invoke) — a capability |
| Sequential work inside one agent's own context | Direct capabilities, not A2A |
| **Parallelism** — a long job runs elsewhere while you continue | **A2A** |

A2A is for parallelism, and the reason it exists as a separate surface is that
the executing agent **does not share your memory.** Asking another agent to
continue your work is briefing a colleague who wasn't in the room — so the
protocol makes that explicit rather than pretending otherwise.

## The brief carries references, not context

A `TaskBrief` carries the job plus the context the executor needs **as
artifact references**, not inlined content. That's deliberate: the other agent
has its own memory, and inlining would imply a shared context that doesn't
exist. Put the context in [Dataforts](/docs/guides/dataforts) and hand over the
refs.

There is a limit, too: a brief is refused locally if its encoded form exceeds
`A2A_MAX_BRIEF_BYTES`, just under nRPC's 4 MiB. The rest of the 4 MiB is kept for
the `TaskRecord` a status reply carries the brief back inside, so a brief that
crossed the wire can always be read back.

The encoded brief is **one joint budget**: the task id, the service and revision
names, every context ref, every tag, the JSON structure and JSON escaping all
come out of it. A service's announced `max_prompt_bytes` is a per-field cap the
provider enforces, and serve time guarantees it is *reachable* — but spending
the budget on refs and tags can still overflow it, and the refusal names both
numbers. In Rust, query `a2a_announceable_prompt_bytes(service_id, revision)`
rather than hardcoding a figure; the constants are derived from the transport
and move with it. TypeScript and Python do not expose that function; there, an
unreachable `max_prompt_bytes` is refused when you serve the catalog.

The check happens before anything is sent, and a configured service may not
announce a `max_prompt_bytes` above the reachable ceiling
(`ServeError::A2aUndeliverableBounds`).

The executor has limits of its own, because it keeps the briefs it accepts:

- A configured service takes at most 64 KiB beside the prompt: ids, refs and
  tags together. Its journal keeps every reserved brief and is rewritten whole on
  each change, so announce a large `max_prompt_bytes` only where you need it.
- A free executor (`serve_a2a`) publishes no bounds. It keeps up to 64 MiB of
  large briefs for one submitter and 256 MiB in all, and refuses more until older
  tasks are retired.

**Replies are bounded too.** A status record or a result over 4 MiB answers
`ERR_A2A_REPLY_TOO_LARGE` naming what overflowed. A result of up to 64 KiB
(`A2A_MAX_RESULT_BYTES`) always fits. Discovery is paginated, so a
large catalog is walked rather than truncated; provider-authored diagnostic
prose is truncated with the cut marked, because a verdict is worth delivering
even abbreviated, while an offer or a result never is.

A long prompt is still a design signal. Every status reply carries the whole
brief back, so you pay for it on each poll: put the bulk in an artifact ref,
which is what briefs carry refs for.

## Control calls are bounded in time

Every A2A verb — submit, status, cancel, describe, prepare — is a short control
call, and each carries a hard `A2A_CALL_TIMEOUT` (30s). The *task* stays
unbounded; only the round trip is bounded.

This matters because a request delivered to a live service whose handler never
answers would otherwise park the caller permanently: `CallOptions::deadline`
defaults to "wait forever". An expired deadline is `A2aFlowError::Timeout` in
Rust and a thrown error in TypeScript and Python. Either way it says
**unknown**, not failed — so retry it. Every verb is idempotent per
`(owner, task id)`, and a submit that did land answers with the existing task
rather than starting a second run.

The same bound applies to the payment channel: an unanswered `pay` becomes a
*retryable* channel error, which is what moves a durable purchase attempt to
`unknown` (resumable by re-sending the identical stored payload) instead of
claiming a payment did not happen after its authorization already left the
process.

## Lifecycle

```text
requested → accepted → running → completed{ref} | failed | cancelled
                                 | interrupted{detail}
```

`completed` carries a reference to the result, for the same reason the brief
carries references to the input.

`interrupted` says the executor's outcome is not knowable from this
process — a restart interrupted the run — and only a configured catalog
([paid services](#paid-services)) ever produces one.

## Executor side

The executor is the code that runs a task and returns a reference to its
result. Go has no A2A surface, so the examples on this page are Rust,
TypeScript and Python.

```rust
struct Summarize;

#[async_trait::async_trait]
impl TaskExecutor for Summarize {
    async fn run(&self, brief: TaskBrief, cancel: CancelToken) -> Result<String, String> {
        // Read brief.context_refs, do the work, stop when `cancel` trips.
        Ok(format!("blob://summary/{}", brief.task_id))
    }
}

let handles = mesh.serve_a2a(TaskRegistry::new(), Arc::new(Summarize))?;
// Hold the handles for as long as this agent should accept tasks:
// dropping them unregisters the services.
```

```typescript
const handle = await mesh.serveA2a(async (brief) => {
  // Read brief.contextRefs, do the work.
  return `blob://summary/${brief.taskId}`;
});
// The node owns the services: they stay up until handle.stop()
// or the node shuts down.
```

```python
async def run_task(task_id, prompt, context_refs, tags):
    # Read context_refs, do the work.
    return f"blob://summary/{task_id}"

handle = mesh.serve_a2a(run_task)
# The node owns the services: they stay up until handle.stop()
# or the node shuts down.
```

Serving registers three services at once: accept a brief (spawning the
executor), answer status, and cancel. Rollback is automatic — if registering
the third fails, the first two unregister as the error returns, so you never
end up half-serving.

A malformed brief does **not** fail out of band. It answers a
`TaskAck { accepted: false }` that the requester reads, so a bad submission is
a value on the happy path rather than an exception on a background task.

The node must be `start()`ed before serving.

## Requester side

```rust
let brief = TaskBrief::new("summarize the filings")
    .with_context_refs(vec!["blob://q3-filings".to_string()]);
let ack = mesh.submit_task(target, &brief).await?;            // TaskAck
let rec = mesh.task_status(target, &ack.task_id).await?;      // Option<TaskRecord>
let stopped = mesh.cancel_task(target, &ack.task_id).await?;  // bool
```

```typescript
const refs = ['blob://q3-filings'];
const taskId = await mesh.submitTask(target, 'summarize the filings', refs);
const status = await mesh.taskStatus(target, taskId);    // JSON string | null
const stopped = await mesh.cancelTask(target, taskId);   // boolean
```

```python
refs = ["blob://q3-filings"]
task_id = mesh.submit_task(target, "summarize the filings", refs)
status = mesh.task_status(target, task_id)    # JSON string, or None
stopped = mesh.cancel_task(target, task_id)   # bool
```

Rust builds a `TaskBrief` and reads the `TaskAck` back, so a rejected brief is
`ack.accepted == false`. TypeScript and Python take the prompt, context refs
and tags as arguments and return the accepted task id; a rejected brief is
thrown as an error that carries the executor's reason. Their status is the
`TaskRecord` as a JSON string (`{brief, state, updated_at}`).

A status of `None` (`null` in TypeScript) means the executor has no record of
that id, which is different from "the task failed." Cancel returns whether the
cancel took effect. A Rust executor observes it through its `CancelToken`
rather than being killed, so it can stop cleanly; a Python executor's
coroutine is cancelled; a TypeScript executor cannot be interrupted (see
[Bindings](#bindings)).

## Paid services

Free and paid are **provider configuration**, never something a caller
selects. `serve_a2a` above is the free path and is unchanged. The strict
sibling takes a catalog in which every service is *explicitly* one or the
other:

```rust
// `offer` is an A2aOffer; `engine` is an Arc of the net-payments PaymentEngine.
let journal = A2aAdmissionJournal::open("state/a2a-journal.json").await?;
let mut services = BTreeMap::new();
services.insert("summarize".to_string(), A2aServicePolicy::Paid(offer));
let config = A2aServiceConfig::new(services)
    .with_payment(Arc::new(EngineTaskAdmissionGate::new(engine)))
    .with_journal(journal);

let serving = mesh.serve_a2a_configured(registry, executor, config)?;
// serving.handles — hold them, as above.
// serving.store   — the durable admission records (below).
```

```typescript
const provider = createPaymentProvider(mesh, {
  statePath: 'state/engine.json',
  facilitatorUrl: 'https://facilitator.example.com',
});
const terms = await provider.pricingTerms(
  `${mesh.nodeId()}/net.a2a.task/summarize`,
  requirementsJson,
);
const handle = await provider.serveA2aConfigured(
  // brief.service and brief.revision are set
  async (brief) => runTheJob(brief),
  { summarize: { revision: 'r1', pricingTerms: terms,
                 bounds: { maxPromptBytes: 1024n, maxContextRefs: 8n, maxTags: 8n,
                           maxTagBytes: 64n, maxInFlight: 4n },
                 reservationTtlSecs: 600n, reservationRetentionSecs: 604800n,
                 retentionSecs: 3600n } },
  'state/a2a-journal.json',
);
```

```python
provider = create_payment_provider(
    mesh, "state/engine.json",
    facilitator_url="https://facilitator.example.com",
)
terms = provider.pricing_terms(
    f"{mesh.node_id}/net.a2a.task/summarize", requirements_json
)

async def run_task(task_id, prompt, context_refs, tags, *, service, revision):
    return await run_the_job(task_id, prompt, context_refs)

handle = provider.serve_a2a_configured(
    run_task,
    {"summarize": {"revision": "r1", "pricing_terms": terms,
                   "bounds": {"max_prompt_bytes": 1024, "max_context_refs": 8,
                              "max_tags": 8, "max_tag_bytes": 64,
                              "max_in_flight": 4},
                   "reservation_ttl_secs": 600,
                   "reservation_retention_secs": 604800,
                   "retention_secs": 3600}},
    "state/a2a-journal.json",
)
```

In Rust the serving call hangs off the `Mesh` and you supply the gate and the
journal. In TypeScript and Python it hangs off a `PaymentProvider`, which owns
the payment engine and opens the journal at the path you pass.

Each catalog entry is a `Free(offer)` or a `Paid(offer)`, and the offer
carries the service id, its revision, the bounds a brief must fit, the
`net.pricing.terms@1` document for a paid service, and three retention
windows. TypeScript and Python have one entry shape instead of two variants:
an entry with pricing terms is paid, and one without is free. Callers read
the catalog by describing the provider node:

```rust
let offers = mesh.describe_a2a(target).await?;   // Vec<A2aOffer>
```

```typescript
const offers = await mesh.describeA2a(target);   // JSON array of offers
```

```python
offers = mesh.describe_a2a(target)   # JSON array of offers
```

**A paid service never degrades to free.** Each of these is a refusal to
start, not a warning:

| Misconfiguration | Serve-time refusal |
|---|---|
| `Paid` entry with no pricing terms | `MissingPricingTerms` |
| `Free` entry carrying pricing terms | `UnenforceablePricing` |
| any `Paid` entry with no payment gate, or no admission journal | `A2aPaidMisconfigured` |

A catalog of only `Free` entries needs neither a gate nor a journal — but
free means *no payment*, not *no policy*. Free services still run the
application preflight and still enforce capacity, so an oversized or
unauthorized brief is refused there too.

### Prepare, purchase, submit

The ordering is the whole design: everything that can refuse the work
happens **before a quote exists**, and the launch is claimed durably
**before the executor is spawned**.

| Step | What it does | Money |
|---|---|---|
| `prepare` | validates the brief, runs the provider's preflight, reserves capacity, mints the admission id, quotes, and persists the attempt | none — no funds move |
| `purchase` | consumes the quote prepare stored against *that* reservation, runs spend policy, pays once, stores the evidence | the one charge |
| `submit` | sends the brief with its evidence; the provider redeems, claims the launch, then runs it | none |

`prepare` answers `busy` when the service is at `max_in_flight`. Nothing was
reserved and nothing was quoted, so it is safe to retry — and it is also how
a first call that is not yet routable to the provider reports itself.

The quote commits to the admission id and to a hash of the exact brief, so
the same proof presented under another reservation — or by another peer —
does not compute the provider's expected hash, and the redemption is
refused before anything runs. A retry of an identical submission returns
the original task rather than buying a second run.

The caller-side flow keeps a durable attempt per task, so a lost reply is
**resumed, never re-quoted**: the stored payload is re-sent and the engine
answers with the original verdict.

The durable caller flow is `A2aCallerFlow` from the `net-payments` crate in
Rust, and the `CapabilityGateway` in TypeScript and Python:

```rust
// `flow` is a net_payments::flow::a2a::A2aCallerFlow.
let brief = TaskBrief::new("the filings")
    .with_task_id("filing-42")
    .with_service("summarize", "r1");
let prepared = flow.prepare_task(provider_node, &offer, &brief).await?;
let mut bought = flow.purchase_task(provider_node, "filing-42").await;
for _ in 0..3 {
    let A2aPurchase::Unknown { .. } = bought else { break };
    // A lost reply: this re-sends the stored payload, it never buys twice.
    bought = flow.purchase_task(provider_node, "filing-42").await;
}
if let A2aPurchase::Paid { .. } = bought {
    let submitted = flow.submit_task(provider_node, "filing-42").await;  // A2aSubmit
}
```

```typescript
const gateway = createCapabilityGateway(caller, {
  paymentPolicyPath: 'state/spend-policy.json',
  paymentProfile: 'production',
  a2aPurchasePath: 'state/a2a-purchases.json',
});
const env = await gateway.prepareTask(providerNodeId, 'summarize', 'the filings');
if (JSON.parse(env).status === 'ok') {             // a status is safe to JSON.parse
  const prepared = a2aDocument(env, '/prepared');  // the document is not
  let bought = JSON.parse(await gateway.purchaseTask(prepared));
  for (let i = 0; bought.status === 'unknown' && i < 3; i++) {
    // A lost reply: this re-sends the stored payload, it never buys twice.
    bought = JSON.parse(await gateway.purchaseTask(prepared));
  }
  if (bought.status === 'paid') await gateway.submitTask(prepared);
}
```

```python
gateway = create_capability_gateway(
    caller,
    payment_policy_path="state/spend-policy.json",
    payment_profile="production",
    a2a_purchase_path="state/a2a-purchases.json",
)
env = json.loads(gateway.prepare_task(provider_node_id, "summarize", "the filings"))
if env["status"] == "ok":
    prepared = json.dumps(env["prepared"])
    bought = json.loads(gateway.purchase_task(prepared))
    for _ in range(3):
        if bought["status"] != "unknown":
            break
        # A lost reply: this re-sends the stored payload, it never buys twice.
        bought = json.loads(gateway.purchase_task(prepared))
    if bought["status"] == "paid":
        gateway.submit_task(prepared)
```

The TypeScript and Python verbs return JSON strings with a `status` field.
Check that the prepare envelope's status is `ok` before extracting `prepared`:
`rejected`, `busy`, `retired` and `conflict` carry no usable document. Of
those, retry `busy`, and a `conflict` whose envelope says `retryable: true`
(the purchase store failed transiently while reading the quote back). A plain
`conflict` means the task id already stands for something else, and retrying
cannot change that. A purchase that answers `unknown` lost
its reply, so call `purchaseTask` / `purchase_task` again: it re-sends the
stored payload and cannot buy twice. An attempt that stays `unknown` (the
provider is gone or has purged the quote) waits in `a2aAttempts` /
`a2a_attempts` for an operator's `a2aResolveAttempt` / `a2a_resolve_attempt`.
The Python gateway is synchronous; from asyncio, run each verb with
`asyncio.to_thread`.

### Refusals

Payment and admission refusals are not exceptions on a background task,
and they are not the in-body rejection either. They arrive as the
`ERR_PAYMENT` application error carrying a human message *and* a
machine-readable failure schematic:

| Reason | Means | Retry? |
|---|---|---|
| `missing_quote` | paid submit with no quote header; the gate was never consulted | after paying |
| `binding_required` | a quote id alone; a task always needs the payer's signature | after signing |
| `binding_rejected` | the binding does not match the recorded purchase | no |
| `no_reservation` | the provider holds no admission record for this task | no — reconcile |
| `input_binding_mismatch` | the quote commits to different work than the brief | no |
| `admission_revoked` | the provider can no longer admit work that may already be paid | no — operator |
| `journal_unavailable` | the admission store refused a write, so nothing started | **yes**, same proof |

Everything non-financial stays where it always was, in-body as
`TaskAck { accepted: false }`: an unknown service, a stale revision, a
brief outside the bounds, `Busy` at capacity, and `Retired` once a result
has aged out.

### What a restart surfaces

A paid provider keeps a durable admission record per task, and the launch
ledger that record writes is never pruned automatically. A successor
process reads what it finds conservatively, so an interrupted run is
reported as ambiguous rather than silently repeated:

| Record found | `task_status` answers | An identical retry does |
|---|---|---|
| reserved, unexpired | `null` — nothing ran | redeems (idempotently) and launches once |
| reserved, expired | `null` | re-acquires capacity, or `Busy` — the gate is not called |
| paid, never launched | `interrupted{paid_not_started}` | resumes on the recorded payment, no second charge, launches once |
| launched, no outcome | `interrupted{outcome_unknown}` | acknowledges the task and **never relaunches** |
| revoked after payment | `interrupted{admission_revoked}` | refuses again; an operator resolves it |
| terminal | the recorded state, until retention | acknowledges the task |
| ledger only, result retired | `null` | `Retired` |

`interrupted` is the one state this path adds to the status wire, and only
a configured catalog produces it. Python and Node hand the status back as
JSON and pass it through; a Rust requester built before it existed cannot
decode a record carrying it.

Records in the last three rows are the operator's queue. They are **never
pruned automatically** — money moved, or may have — and an operator
resolving them is the only exit.

## Bindings

| Binding | Surface |
|---|---|
| Rust | `serve_a2a`, `submit_task`, `task_status`, `cancel_task` |
| Python | `serve_a2a(callback)`, `submit_task(...)`, `task_status(node, id)`, `cancel_task(node, id)` |
| Node / TypeScript | `serveA2a(executor, options?)`, `submitTask(...)`, `taskStatus(...)`, `cancelTask(...)` |
| Go | **Not available** — no A2A surface in the Go binding today |

The paid path is narrower, because a paid provider needs a payment engine
and a durable journal beside it:

| Binding | Paid surface |
|---|---|
| Rust | `serve_a2a_configured`, `describe_a2a`, `prepare_a2a`, `submit_task_paid`; buy durably with `A2aCallerFlow` from `net-payments` |
| Python | serve with `PaymentProvider.serve_a2a_configured`; buy with `CapabilityGateway.prepare_task` / `purchase_task` / `submit_task`; raw `describe_a2a` / `submit_task_paid` on the mesh node; from `net_sdk`, build both with `create_payment_provider` / `create_capability_gateway` |
| Node / TypeScript | serve with `PaymentProvider.serveA2aConfigured`; buy with `CapabilityGateway.prepareTask` / `purchaseTask` / `submitTask`; raw `NetMesh.describeA2a` / `submitTaskPaid`; from `@net-mesh/sdk`, build both with `createPaymentProvider` / `createCapabilityGateway` |
| Go | **Not available** |

The TypeScript names in the snippets above (`createPaymentProvider`,
`createCapabilityGateway`, `a2aDocument`, `a2aU64`, `classifyError`) are all
exported from `@net-mesh/sdk`. The Python factories are exported from
`net_sdk`.

Three Node-specific rules:

- **Hand documents back with `a2aDocument`, read u64 fields with `a2aU64`.**
  Paid-A2A documents carry u64 integers — `prepared.provider_node`, a quote's
  `expires_at_ns`, recovery generations — and `JSON.parse` rounds anything
  above 2^53, so a `prepared` document round-tripped through it can name a
  different provider. Status strings and messages are safe to `JSON.parse`.
- **Errors are prefixed native `Error`s until `classifyError` types them**:
  `PaymentRefusedError` (with the provider's schematic, kept byte-exact),
  `JournalOwnedElsewhereError`, `A2aInvalidArgumentError`.
- **A JS executor cannot be aborted from outside.** A cancel — or the
  `handlerTimeoutMs` deadline (default one hour) — records the task's terminal
  state and discards the handler's eventual result, but the handler's own side
  effects continue unless it cooperates. On a paid service a timeout is a
  terminal execution failure, never a refund. And `stop()` / `close()` retire
  the registration without releasing the admission journal while a launched
  task can still record its outcome.

## See also

- [Agent Identity](/docs/concepts/agent-identity) — the delegation chain an enrolled agent carries
- [Tool Federation](/docs/concepts/tool-federation) — publishing tools other agents discover
- [Blob Storage (Dataforts)](/docs/guides/dataforts) — where brief and result refs point
- [Submitted Is Not Completed](/docs/guides/submitted-is-not-completed)
