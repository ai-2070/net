---
title: GPU Federation
description: "Route inference requests across clusters and regions: one node per cluster, one service per model, and signed readiness choosing the site."
---

# GPU Federation

You run inference in several clusters. Each has its own scheduler, and each knows
when it could start another request. This guide puts one Net node in front of each
cluster, so a request entering anywhere is streamed from a cluster that is ready
for it.

Net chooses the **site**. The cluster's own scheduler still chooses the GPU. Net
does not see individual GPUs, and it does not settle payment: a site writes a
usage record and your billing reads it.

```text
serverless endpoint ──HTTPS──▶ ingress node ──org call──▶ site node ──▶ your scheduler
                                    ◀────────── token stream ──────────
```

All nodes here belong to one organization. Set that up first with
[Private capabilities](/docs/guides/private-capabilities). A complete, runnable
version of this page is `sdk/examples/gpu_federation` in the repository.

## A site

Build the node with sensing on. Readiness is ordered by a boot counter, so the
counter has to come from a file that survives restarts:

```rust
use net_sdk::sensing::{next_incarnation, FileIncarnation};

let mut boot = FileIncarnation::new("/var/lib/net/sensing.boot");
let mesh = MeshBuilder::new("0.0.0.0:7000", &psk)?
    .identity(identity)
    .enable_sensing()
    .sensing_incarnation(next_incarnation(&mut boot)?)
    .build()
    .await?;
mesh.install_org_authority(Path::new("/etc/net/authority"))?;
```

From here on the node accepts sessions from your organization's members only. To
federate with another organization, list it on both sides with
`set_session_membership`.

Serve **one service per model**. Readiness is tracked per capability, so this makes
it a fact about one model at one site:

```rust
mesh.serve_org_streaming("infer.llama-70b", OrgAccess::SameOrg,
    move |caller: OrgCaller, request: InferRequest, sink| {
        let cluster = cluster.clone();
        async move {
            let Some(job) = cluster.admit(&request) else {
                // Nothing ran, so the caller may safely place the call again.
                return sink.send_wait(&InferEvent::Busy).await;
            };
            // Stream tokens, then record usage for billing.
            job.stream_to(sink, caller.entity).await
        }
    })?;
```

Then answer the readiness question from your scheduler's state:

```rust
struct Readiness { cluster: Arc<Cluster> }

impl ReadinessEvaluator for Readiness {
    fn evaluate(&self, _request: &EvaluationRequest<'_>) -> ReadinessEvaluation {
        match self.cluster.estimated_wait("llama-70b") {
            Some(wait) if wait <= DEFAULT_PROVIDER_START_WITHIN =>
                ReadinessEvaluation::Ready { estimated_start: Some(wait) },
            // Not in time, but say when: with no site ready, the soonest is tried first.
            wait => ReadinessEvaluation::NotReady { reason: 1, estimated_start: wait },
        }
    }
}

let readiness = mesh.sensing()?.provide(
    CapabilityId::new("nrpc:infer.llama-70b"),
    Arc::new(Readiness { cluster }),
)?;

// Whenever a slot frees, the queue grows, or a model finishes loading:
readiness.changed();
```

`evaluate` must be quick and must not block. Keep `readiness` alive: dropping it
withdraws the answer.

### Report an honest wait

Callers rank ready sites by `estimated_start` plus the measured round trip to them,
so a distant site is used only when the wait nearby is longer than the trip. A site turning
ready or not ready reaches them at once, and so does an estimate that moved by 50 ms
or more. Signal every scheduler change with `changed()`; smaller moves are held
until the next two-second sample.

The wait includes loading the model. If every site has it cold, the one that loads it
soonest gets the request, and later requests wait for that copy while that is quicker
than loading another.

### Check the wait on arrival

Two ingresses can pick the same idle site before either sees the other's request. So
send the wait you expected along with the request. If the site's real wait is longer by
more than a round trip, have it refuse at once and name the real one, and place the
request again with that added in [`charging`](#overflow-to-a-partner). Let the last
attempt take any wait. In our simulation this halved the slowest answers at 80% load.

Say ready for as long as a caller would accept the wait. The example uses the same
two seconds a call asks for by default. A site that says not ready early gives up
its estimate, and when every site is busy the caller can no longer tell which queue
is shortest.

Not ready is advice, not a refusal. If every site is not ready, calls still go
out, so a site must be able to answer `Busy`.

### Estimate the wait of a real server

vLLM, LM Studio and similar servers do not say how long a request will wait.
Estimate it: the requests ahead, times the mean of what the last ones took, over
the number the server runs at once. Do not use the client's `max_tokens`. Answers
end long before it, so it overstates the wait several times over.

`examples/gpu-federation` does this for any server with an OpenAI-style API.

## An ingress

The ingress is an ordinary node in the same organization, also built with
`enable_sensing()`. Connect it to every site it may call: protected calls need a
direct session. Then make one call per request:

```rust
let org = mesh.org(credentials)?;

let mut tokens = org
    .call_streaming::<_, InferEvent>("infer.llama-70b", &request)
    .await?;
while let Some(event) = tokens.next().await {
    forward(event?).await?;
}
```

There is no provider selection in this code. The call orders the sites by
readiness and route, picks one, and stays with it for the whole stream. It is
never retried for you. Place it again after `Busy` or a failure, but never after the
first token.

One ingress senses at most 32 sites per model. Further sites stay callable but
have no readiness.

### Send prompts longer than 8 KB

A request to a protected service has to fit in one packet, about 8 KB with its
proof. So does each item of a streamed answer. Most real prompts are longer, and
such a call fails with an encoding error.

Serve with `serve_org_duplex` and call with `call_duplex` instead. The first item
describes the request, the next ones carry the body in pieces, and the answer
streams back as before. Site selection, `preferring` and cancelling work the same.
`Upload` in the example does this.

### Return a conversation to its cache

Every turn of a chat repeats the earlier ones. A site that still holds the
conversation reads only what is new, so remember where each one last ran and give
that site a head start:

```rust
// What reading the known part of the prompt again would cost elsewhere.
let head_start = Duration::from_secs_f64(known_tokens as f64 / 3_000.0);

let mut tokens = org
    .preferring(home, head_start)
    .call_streaming::<_, InferEvent>("infer.llama-70b", &request)
    .await?;
let home = tokens.provider_node_id(); // for the next turn
```

The site is chosen unless another could start sooner by more than the head start. A
long document goes back and waits; a short chat moves on when its site is busy. This
is not a pin: a site that is gone or not ready is passed over.

For a long prompt, add `.insisting()`. The call then keeps to a site that is too busy
to be ready, unless another one is idle. Moving to a second busy site would make it
read the whole prompt again while everyone there waits.

An estimate of the prompt speed is enough. In the example, half to four times the
real value gave nearly the same result. The site does not say when it evicts a
conversation, so an old one can return to a site that has to read it all again.

### Place a long first prompt

A new conversation has no cache to return to, and a site twice as fast reads a long
prompt in half the time. Charge each **idle** site the time it would take to read
this one, and every other site the slowest of those times:

```rust
// Per site, from the speed it announces (`capabilities_of`). Measure it: time a long
// prompt with one token of answer when the site starts.
let reading: HashMap<u64, Duration> = reading_times(&prompt);
let slowest = reading.values().max().copied().unwrap_or_default();
let org = org.charging(move |site| {
    let idle = site.estimated_start == Some(Duration::ZERO);
    let time = reading.get(&site.node_id).filter(|_| idle);
    time.copied().unwrap_or(slowest)
});
```

The round trip is already in the cost, so a near site wins unless a far one saves
more than the trip. Only idle sites differ. When none has a free slot, fast sites are
needed for the conversations they already hold, and placing by speed makes everyone
slower.

`charging` ranks every organization's sites together. If partners lend you sites, add
their [price](#overflow-to-a-partner) in the same closure.

### Survive a site that disappears

A site that shuts down ends its calls with an error that says so. One that loses
power or its link says nothing. Net notices that packets to it go unanswered, and
from then on new calls try every other site first.

A request that was already sent there is yours to place again, as long as no token
has arrived. The site may have done part of the work, which costs GPU time and
changes no answer. `peer_is_silent` tells you within about two seconds, long before
the call itself ends:

```rust
let site = tokens.provider_node_id();
tokio::select! {
    first = tokens.next() => { /* the answer has begun */ }
    () = until_silent(mesh.node(), site) => { /* place it again */ }
}
```

`until_silent` polls `node.peer_is_silent(site)`. It needs `enable_sensing()` to
notice a site that had already accepted the request.

When you place a request again, pass the sites that failed it to
`org.avoiding(&failed)`. A site's last readiness answer can outlive it by seconds,
and this puts it last whatever it said.

### Let sites restart and change models

Call `mesh.keep_attached(site)` on the ingress for every site it dials. A site that
restarts does not know its callers, so they have to dial it again. They do so about
a second after it is back.

To take a model down, first answer "not ready" and refuse new requests, let the
running ones finish, then drop the `ServeHandle`. A request that was on its way is
refused as `Unavailable` or `NotFound`, and is safe to place at another site.

If a model only reloads, keep its service up and answer "not ready" meanwhile. That
reaches callers at once. Dropping and serving it again is an announcement, and a node
sends at most four of those in quick succession, then one every 10 seconds.

### An HTTP endpoint for serverless functions

A serverless function cannot hold mesh sessions, so let the ingress process serve
HTTP and make the call on its behalf. `examples/gpu-federation` is an OpenAI-style
endpoint that does this. Three details matter in your own:

- Wait for the first item before you send the status line. If every site answers
  `Busy`, you can still return a clean `503`.
- Tie the call to the response body. When the client hangs up, dropping the stream
  cancels the call at the site.
- If a stream fails after the first token, report the error in the stream. Never
  end it as if the answer were complete.

## When it helps

The example replays the same load with sensing off and on. With sensing off, a
call compares two sites by how many calls this ingress already has open there. With
sensing on, those open calls decide only between sites whose waits are within 50 ms
of the best.

| Sites | Sensing off, p95 | Sensing on, p95 |
| --- | --- | --- |
| Uneven sizes, one cold model | 1185 ms | 210 ms |
| Six identical, warm sites | 257 ms | 143 ms |

The figures are time to first token on simulated clusters, all on one machine,
averaged over six runs. Single runs vary a lot. Read them for direction, not as a
benchmark.

Turn sensing on when sites differ in size, speed or loaded models, or when several
ingresses share them. Between interchangeable sites it still helps, but less.

For chats and agents, returning to the cache matters more than anything above. The
same simulated sites, with conversations and 80 ms between regions, averaged over
four runs:

| Routing | p50 | p95 | p99 |
| --- | --- | --- | --- |
| Sensing off | 405 ms | 8328 ms | 14979 ms |
| Sensing on | 79 ms | 4211 ms | 10949 ms |
| + a conversation prefers its site | 62 ms | 850 ms | 5332 ms |
| + a new one goes to the fastest idle reader | 64 ms | 446 ms | 3894 ms |

## Overflow to a partner

Another organization can lend you its sites. It serves the same service name with
`OrgAccess::SameOrgOrGranted`, so its own members keep using it, and issues yours
a grant for that capability:

```bash
net-mesh org grant-capability ... --discover --invoke --sense --audience-out <PATH>
```

Bind the grant into the ingress's credentials, connect to the partner's sites, and
the same `call_streaming` covers both organizations. **Ask for `--sense`.** With it,
the partner's sites are ranked by their live readiness like your own. Without it they
are tried in a fixed order, however busy they are. See
[Private capabilities](/docs/guides/private-capabilities) for grants and keys.

**Your own ready sites come first**, however long they queue. A partner is called
once none of yours can start within the bound. To use it sooner, put a price on it.
The price is in time, and is added to the partner's round trip and wait:

```rust
let ours = org.acting_org();
let org = org.charging(move |site| {
    if site.organization == ours {
        Duration::ZERO
    } else {
        Duration::from_millis(500)
    }
});
```

Here a partner's site takes a call once your own would start half a second later.
All sites are then weighed together, so `preferring` can also bring a conversation
back to a partner. The closure sees each site's node id, so it can price single
sites too.

A sensing watch covers your own organization only. Calls sense a partner's sites
from the first one on, but code that reads a watch does not see them.

## See the fleet

A node watches at most 4,096 pairs of model and site. Past that, it logs a warning
for each model with sites it cannot watch, and their rows in a snapshot say so with
`is_watched()`. Such a site still gets requests, after those known to be ready. Split
the models between ingresses to stay under the limit.

Routing uses only the readiness above. For an operator's view, announce the facts
that rarely change on the public plane. Any node on the mesh can read them:

```rust
mesh.announce_capabilities(
    CapabilitySet::new()
        .with_hardware(hardware)
        .with_limits(ResourceLimits::new().with_max_concurrent(64))
        .with_region_scope("us-east")
        .add_tag("model:llama-70b"),
).await?;
```

`capability_capacity_ranking` then groups sites by region and sums their request
slots. Do not put load in the capability set; announcements are limited to one
every ten seconds. Publish live load per GPU pool with `publish_island_topology`
instead, as in [Gang scheduler](/docs/guides/gang-scheduler).

## Run the example

From `net/crates/net`:

```bash
cd sdk
cargo run --features net,cortex --example gpu_federation
cargo run --features net,cortex --example gpu_federation -- --uniform
cargo run --features net,cortex --example gpu_federation -- --apart-ms 80
cargo run --features net,cortex --example gpu_federation -- --chat --seconds 20
```

Each run takes about 40 seconds. For the HTTP endpoint:

```bash
cd ../examples/gpu-federation
NET_INGRESS_KEY=local-key cargo run
```
