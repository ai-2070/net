# GPU federation for inference

## Status

**Approved 2026-12-24. Stages 0 to 3 are done, and so is the HTTP ingress of
Stage 4. The rest of Stage 4 has not been started.** The owner started the work without choosing on the four
decisions at the end, so the recommended option applies to each. The Stage 0
findings corrected one claim of the first draft (the baseline). Source was
read at `bd1a801b4` (`master`). Paths are relative to `net/crates/net/`
unless they start with `docs/`.

Owner decisions already taken (2026-12-24):

- **Single organization.** Cross-fleet routing is out of this plan.
- **No per-GPU detail in the capability schema.** Choosing a GPU inside a
  datacenter is the job of that datacenter's own scheduler, a layer below
  Net. GPU pools are modelled as islands.
- **No settlement.** Billing is the cloud provider's. Net emits usage
  records and nothing else. `net-payments` is not involved.

## Goal

Route an inference request to the site that can start it soonest, across
datacenters, without the caller naming a site. Show it working in a demo
that measures the gain.

The request path this plan assumes:

```text
serverless endpoint ──HTTPS──▶ ingress (a Net node, one per region)
ingress ── org.call_streaming("infer.<model>") ──▶ site (a Net node)
site ── local scheduler ──▶ a GPU          (not Net's concern)
site ── token stream ──▶ ingress ──▶ endpoint
```

## The layering

A **site** is one Net node that fronts one cluster and its scheduler
(Kubernetes, Slurm, a Triton or vLLM fleet). It tells the mesh three things:

1. which models the cluster serves,
2. what GPU pools it has, and
3. how soon it could start a new request for each model.

It never announces an individual GPU's queue. Net picks the site; the site's
scheduler picks the GPU.

This granularity also fits a limit in the substrate. An exact sensing watch
covers at most 32 providers per capability (`MAX_ORG_SENSING_POPULATION`,
`src/adapter/net/mesh.rs:10272`). Thirty-two sites per model per ingress is
workable. Thirty-two GPUs is not. Sites past the bound stay callable; they
are just not sensed.

## What is reused

Every row was read at the cited line.

| Need | Existing surface | Source |
|---|---|---|
| Serve a model as a protected streaming service | `Mesh::serve_org_streaming` | `sdk/src/org/serve.rs:265` |
| Call it without naming a provider | `OrgClient::call_streaming` | `sdk/src/org/call.rs:733` |
| Order candidates by readiness | The same call plans through `SensedSelection` and `apply_sensed_order` | `sdk/src/org/call.rs:963`, `:1171` |
| Publish readiness from a value | `SensingClient::provide_value`, `ReadinessValue::Ready { estimated_start }` | `sdk/src/sensing/value.rs:167`, `:41` |
| Turn sensing on and sign under a boot epoch | `MeshBuilder::enable_sensing`, `sensing_incarnation`; `FileIncarnation` | `sdk/src/mesh.rs:486`, `:503` |
| Describe a GPU pool with live load | `IslandRecord { units, capabilities, load, p50_latency_us }`, `Mesh::publish_island_topology` | `src/adapter/net/behavior/fold/island.rs:112`, `sdk/src/mesh.rs:1851` |
| Announce models and GPU class | `software.model.*`, `hardware.gpu.*` tags; each model is its own signed entry | `docs/CAPABILITIES_SCHEMA.md`, `docs/BEHAVIOR.md` |
| Operator view of capacity | `Mesh::capability_capacity_ranking` | `sdk/src/mesh.rs:2064` |
| One shared owner audience across members | `NodeAuthority::adopt_with_audience` | `src/adapter/net/behavior/org_authority.rs:781` |

The important consequence: **the ingress needs no selector of its own.**
`OrgClient::call_streaming` already applies the sensed order beneath the
call.

The baseline is not naive either. When sensing has no verdict for any
candidate, the call spreads load (`select_spread`, `sdk/src/org/call.rs`): two
sites are drawn at random and the one with fewer calls outstanding **from
this ingress** wins. With equal counts it takes the first site by
`EntityId`. That signal is instant, but it cannot see another ingress's
load, a site's size or speed, or a cold model. Readiness sees all of those
and arrives a little late. The demo measures that trade.

## Design

### Site

- **Service per model.** A site serves `infer.<model>` for each model it
  offers. Sensing is keyed by capability, so this makes readiness a fact
  about one (site, model) pair. One `infer` service with a model argument
  would give one readiness value for the whole site.
- **Readiness.** For each served model the site registers a
  `ReadinessEvaluator` that reads the scheduler when an answer is signed, and
  calls `changed()` when the scheduler's state moves: a slot frees, the queue
  grows, a model finishes loading. `estimated_start` is the scheduler's own
  estimate of the wait. A full queue is `NotReady`. (`provide_value` does the
  same from a stored value and is what the language bindings use.)
- **A short ready threshold.** (No longer needed; see "Follow-up in the
  core".) A change between ready and not ready reaches
  every ingress at once. A changed *estimate* waits for the ingress's next
  sample, up to two seconds later (`sensing/delivery.rs`, "a status edge is
  never held"). So a site that stays ready while its queue grows keeps
  attracting requests on an old estimate. A site therefore answers
  `NotReady` once the wait passes its own `ready_within`, well under the
  two-second bound callers ask. Stage 2 measures the difference.
- **Cold models.** A model that is offered but not loaded reports its load
  time as `estimated_start`. Under the default two-second start bound
  (`DEFAULT_PROVIDER_START_WITHIN`, `sdk/src/sensing/consumer.rs:392`) that
  reads as not ready, so warm sites are preferred and the cold one is still
  eligible when nothing else is.
- **Pools.** One island per GPU pool, republished on each heartbeat with
  `load`, `p50_latency_us` and the models warm on it. Records expire after
  30 s. The demo publishes and displays them; routing does not read them.
- **Static facts.** Model list and GPU class go in the capability set. They
  change rarely, which suits the 10 s announce ceiling. Load never goes
  there.
- **Usage.** On stream end the site writes one record: model, tokens in and
  out, the caller entity from `OrgCaller`, the site. The provider's billing
  reads that log.

### Ingress

- A Net node in the same organization with a dispatcher grant.
- Holds a direct session to every site it may call. Protected RPC is
  direct-session-only.
- One call per request: `org.call_streaming("infer.<model>", &request)`.
  The provider is pinned for the stream and the call is never retried.
- A site that is full answers with a typed "busy" as the first stream item
  and does no work. The ingress may then place a new call, because nothing
  ran. After the first token it never does.

### Known limits

- **Stale readiness can herd.** Between two attestations every request from
  an ingress goes to the same best-ranked site. The caller's own in-flight
  count does not soften this: it feeds only the unsensed spread, and any
  verdict at all switches the call to the sensed order. The demo measures
  the effect.
- **Readiness is one number.** There is no queue depth, free KV-cache, or
  session affinity for prompt-cache reuse.
- **Private services are not in the public fold.** `serve_org` announces on
  the owner-private plane, so `capability_capacity_ranking` sees only what a
  site also announces publicly. The model list and GPU class would be public
  on the mesh. On a mesh closed by its PSK that is acceptable; it is a
  decision below.
- **Multi-GPU encoding stays deferred** (`docs/CAPABILITIES_SCHEMA.md:77`).
  This plan does not touch it.
- **Loopback has no distance.** `--apart-ms` injects it.

## The demo

One Rust example, `sdk/examples/gpu_federation.rs`, all nodes in one process
over loopback UDP.

- **Topology.** One organization, two regions, three sites in each, one
  ingress per region.
- **Simulated scheduler per site.** Fixed slots, tokens per second, a FIFO
  queue, and a model-load delay. It streams fake tokens at its rate.
- **Models.** One served everywhere, one served by a subset with one site
  cold.
- **Load.** Open-loop arrivals with a burst, the same seed for each arm.
- **Arms.** Sensing off on the ingress (the power-of-two spread above);
  sensing on with sites ready for as long as the two-second bound allows; and
  sensing on with a 50 ms `ready_within`. The third arm was added after
  Stage 1 found that estimates lag.
- **Output.** Time to first token at p50 and p99, requests per site, peak
  queue per site, busy refusals, and a capacity table from the public fold.

The example stands its nodes up itself through the public SDK, and the test
includes the same module.

## Stages

**Stage 0 — settle the unverified items. Done.**

- **Issuance needs no `fixtures`.** The org key, certificate, grant and
  `NodeAuthority` types are plain re-exports in `net_sdk::org::types`. The
  example needs only `net` and `cortex`.
- **Selection** is as described under "What is reused": sensed order when
  there is any verdict, otherwise the power-of-two spread.
- **Attestations** follow a two-second sample interval
  (`SENSING_SAMPLE_INTERVAL`) plus every state edge, with edges at least
  50 ms apart. A site must therefore signal each scheduler change.
- **Ranking** is route estimate plus estimated start, lowest first; ties go
  to the lower node id (`scheduler_bridge/readiness.rs:69`).
- **Region** in the public fold is the first `scope:region:` tag, set with
  `CapabilitySet::with_region_scope`.
- **CI discovers `sdk/tests/*.rs` by itself** (the "Run Rust SDK tests"
  step), so the new test needs no pin. Its ordering claims mean it belongs
  in the zero-retry list of `.config/nextest.toml`.

**Stage 1 — the routing core and its witness. Done.** Six witnesses, 15 of 15
stress iterations with no retries. Finding: estimates travel on the two-second
sample, status changes do not; "A short ready threshold" above follows from it.

- The simulated scheduler and the site and ingress wiring, in the example.
- `sdk/tests/gpu_federation.rs`: three sites, real signed readiness.
  Witnesses: a stream reaches a ready site and not a full one; of two ready
  sites the lower estimate wins; a busy refusal does no work and a second
  call succeeds; with sensing off, sequential calls take the deterministic
  first site even when it is full.
- Exit: the witness passes under nextest with `--retries 0`.

**Stage 2 — the measured demo. Done.**

- The arms, the load generator, the printed report, islands and the
  capacity table, usage records.
- The seed fixes the requests, not the timings, which vary between runs.

### Results (2026-12-24)

Time to first token, from arrival, refusals and retries included. Debug
build, 10-core laptop, four to six runs side by side, about 330 requests over
10 s per arm. Six uneven sites, one of them cold for the large model. Ranges
are over seeds 1 to 4.

| Arm | p50 | p95 | p99 | Unanswered | Busy answers |
|---|---|---|---|---|---|
| spread, sensing off | 25–57 ms | 1137–1214 ms | 1730–1921 ms | 0–3 | 36–132 |
| sensed, ready 2 s | 116–244 ms | 747–872 ms | 1098–2932 ms | 0–1 | 29–55 |
| sensed, ready 50 ms | 24 ms | 257–433 ms | 571–1039 ms | 0 | 0–16 |

The same total capacity split into six identical, warm sites
(`--uniform`, seeds 1 and 2):

| Arm | p50 | p95 | p99 | Unanswered |
|---|---|---|---|---|
| spread, sensing off | 23 ms | 265–304 ms | 351–418 ms | 0 |
| sensed, ready 2 s | 384–403 ms | 700–768 ms | 844–882 ms | 0–7 |
| sensed, ready 50 ms | 23–24 ms | 371–447 ms | 487–609 ms | 0 |

Threshold sweep, uneven sites, seed 1, one run each (p50 / p95 / p99 in ms):
0 → 23/546/1436, 20 → 23/495/907, 50 → 24/369/1039, 200 → 25/377/702,
500 → 129/486/1452.

What this said before the two fixes under "Follow-up in the core":

1. **Readiness pays when sites differ**, which is the federation case. With a
   short threshold p95 fell by 63 to 77% against the spread, and no request
   in those four runs went unanswered.
2. **It does not pay between identical sites.** There the plain spread has the
   better tail. A fleet of equal, warm clusters does not need sensing.
3. **Herding is real and the threshold controls it.** With the two-second
   threshold the median is 4 to 17 times worse than the spread's, and the
   largest site's queue fills completely. 20 to 200 ms all worked; one run per
   value does not separate them. Zero flaps and 500 ms already herds.

These are simulated clusters on one machine. The direction should carry over;
the numbers should not be quoted as a product claim.

### Follow-up in the core

The owner asked for two fixes on 2026-12-24, each on its own branch.

**1. Near-ties go to the site with the fewest open calls.** Among viable
sites within 50 ms of the best cost, `org.call` now tries the one with the
fewest of this ingress's own calls open. This relaxes a signed rule; the
decision is recorded in `SENSING_OLB_COMPLETION_PLAN.md` B.5. The results
above predate it.

**2. A changed estimate is delivered at once.** An estimate that moved by
50 ms or more from what a consumer was last told is now an edge, like a
status change (`ESTIMATE_EDGE`, `sensing/delivery.rs`). Before, it waited for
the two-second sample. The site already sent every beat to its direct
callers; the caller was holding it back. So this adds no messages on direct
sessions. Relays and sensing leaders forward more: at most one frame per
downstream per 50 ms, and only for moves of that size.

Live results, mean of six seeds per cell, time to first token in ms:

| | Uneven p50 / p95 / p99 | Identical p50 / p95 / p99 |
|---|---|---|
| Spread, sensing off | 38 / 1185 / 1870 | 24 / 257 / 390 |
| Before, ready 50 ms | 24 / 461 / 1388 | 23 / 422 / 612 |
| Before, ready 2 s | 214 / 721 / 1625 | 324 / 723 / 841 |
| Fix 1, ready 50 ms | 23 / 285 / 1192 | 23 / 179 / 360 |
| Fix 1, ready 2 s | 27 / 485 / 1251 | 24 / 441 / 583 |
| Both, ready 50 ms | 23 / 261 / 823 | 23 / 192 / 401 |
| **Both, ready 2 s** | **23 / 210 / 701** | **23 / 143 / 338** |

A single run is noisy: p95 for the last row ranged from 101 to 274 ms and
from 24 to 282 ms. A virtual-time model over 300 seeds gives the same
picture: 440 → 350 → 223 ms on uneven sites and 432 → 174 → 162 ms on
identical ones, against 141 and 122 ms for a router with perfect knowledge.

This replaces two conclusions above. Sensing now also beats the spread
between identical sites, and a site no longer needs a short ready threshold:
the default two-second bound is the better setting, because a site that says
"not ready" gives up its estimate.

**3. The distance to a site is measured.** Every direct peer used to count as
50 ms away: the proximity graph takes no latency sample for the edge to a
direct peer, so `org.call` could not tell the next room from another
continent. The node now times the session probe (`0x0A03`), which every
current peer already answers, so there is no wire change
(`behavior/direct_rtt.rs`). Sensing leader election still uses the graph's own
samples, because its members must compare the same figures.

Live, 80 ms between an ingress and the other region's sites, mean of six
seeds, sensing on with the two-second bound, p50 / p95 / p99 in ms:

| | Uneven | Identical |
|---|---|---|
| Flat 50 ms per site | 91 / 317 / 760 | 68 / 292 / 468 |
| Measured | 23 / 336 / 639 | 23 / 275 / 490 |
| Sensing off | 106 / 1211 / 1824 | 105 / 327 / 450 |

The median request no longer crosses regions for nothing. The tail is
unchanged within noise: at this load some requests have to cross.

The virtual-time model, with the same 80 ms, puts the load Net carries with
p95 under 250 ms at 30 requests a second without the measurement and 35 with
it. Nearest-region routing carries 30, and regional balancers that share load
data and know each site's size and speed carry 40. The next step that
suggests is to weigh open calls by site capacity.

### Prompt cache (2026-12-24)

`OrgClient::preferring(node, head_start)` gives one provider a head start in
the sensed order. The ingress sets it to the time that reading the known part
of the prompt again would take, for the site a conversation last ran on.

The virtual-time model now lives in `sdk/examples/gpu_federation/model/` and
has conversations and per-site caches. With 80 ms between regions, 60 seeds,
p50 / p95 in ms and the share of prompt tokens reused:

| Policy | Demo load | 1.4 times the load |
|---|---|---|
| Net, no preference | 768 / 5960, 45% | 1284 / 6527, 37% |
| **Net, head start = re-reading cost** | **66 / 946, 88%** | 190 / 2282, 82% |
| Net, pinned | 65 / 1489, 88% | 140 / 1853, 86% |
| Regional balancers, sticky, 1 s polls | 70 / 1301, 89% | 139 / 1736, 86% |
| Nearest region, sticky | 64 / 1416, 88% | 115 / 2393, 84% |

- The strength hardly matters between 0.5 and 4 times the real cost.
- A pin is worse until the sites are overloaded, and better after. The
  preference is lost when a site turns not ready. Keeping it past that point
  helped under overload and cost p95 below it, so it was left out.
- Live, three seeds: p95 3889 ms without the preference, 700 ms with it.

### Placing long prompts (2026-12-24)

A long first prompt has no cache to return to. The ingress now places a new
conversation on the **idle** site that would have read its prompt first, the
trip included. It uses the speed sites announce publicly and steers with
`preferring`, so the core did not change.

Placing by reading time among *all* ready sites matched a perfect router below
full load and failed above it (p95 4137 against 2282 ms at 1.4 times the
demo's load): long prompts took the fast sites that the conversations cached
there needed. Among idle sites only, it was better at every load tried.

Live, 80 ms between regions, mean of four seeds, p50 / p95 / p99 in ms:

| | |
|---|---|
| Sensing off | 405 / 8328 / 14979 |
| Sensing | 79 / 4211 / 10949 |
| + a conversation prefers its site | 62 / 850 / 5332 |
| **+ a new one goes to the fastest idle reader** | **64 / 446 / 3894** |

What is left of the p99 is reading itself: 24,000 tokens take 4.8 s on the
fastest site.

### Under heavy load (2026-12-24)

Three rules for a conversation that comes back, all in `Ingress::client`:

- It stays with its site when that one is too busy to be ready, unless another
  is idle (`OrgClient::insisting`). Another busy site would read the whole
  prompt again while everyone there queues.
- An idle site is charged its real reading time, not that of a middling one.
- Below half a second of reading it does not insist.

Model, p95 / p99 in ms and unanswered, 48 seeds (`model/model.py latency
--scale`):

| Load | Regional LBs, sticky | Net before | Net as shipped |
|---|---|---|---|
| 1 | 1293 / 5549 / 0.1% | 629 / 4108 / 0.0% | 566 / 4071 / 0.0% |
| 1.4 | 1736 / 5627 / 0.5% | 1872 / 5415 / 0.8% | 1378 / 4920 / 0.3% |
| 1.8 | 3021 / 7083 / 4.1% | 4779 / 8703 / 7.6% | 3007 / 6758 / 3.8% |

Live at 1.6 times the load (`--chat --apart-ms 80 --load 160 --seconds 40`, four
seeds a run): p95 about 3600 to 2500 ms, p99 7500 to 5900 ms, unanswered 85 to
39 of 1,362. The same policy varies by some 250 ms in p95 from run to run, so
live runs show the sum of the rules and not each one's share.

Tried in the model and left out:

- Queueing long prompts at a fast site instead of an idle slow one: better p99
  in overload, worse p95 at every load and threshold.
- Sites telling the ingress what they evicted: 3% of p99 at best, once the
  notice has to travel with the next answer.
- A longer start bound than 2 s; leaving a site after a refusal; other choices
  when no site is ready; growing backoff and more attempts. Same or worse.

The "perfect router" places each request where that one starts first. It is no
bound under load: it moves conversations away from their caches.

### When a site vanishes (2026-12-24)

One of two sites cut off without a word, a request every 250 ms: 45 of 240 failed
or waited 3 to 11 s. The last readiness report stayed valid for about 8 s, and the
failed request stream then refused calls at once. Now none fails and none takes
more than 1.5 s:

- A session is *silent* when an answer has been owed for half a second and nothing
  at all has arrived (`NetSession::is_silent`). A resend owes one, and so does a
  probe, sent while a call is pending and the peer has been quiet for a second.
- `org.call` tries silent providers last. It never ends a call for it.
- The ingress places a request again until the first token: after a site that
  stopped, failed or went silent. After the first token an error is final.
- A provider that stops says so (`Internal`, retryable). It used to report
  `Cancelled`, which reads as the caller's own doing and is never retried.

### Sites that restart, join or change models (2026-12-24)

Measured with a request every 100 to 125 ms while the only other site was full.

| Event | Before | Now |
|---|---|---|
| A site restarts (crash or clean stop, down 1 to 8 s) | called again 9 to 19 s after it is up | 1.0 to 1.2 s |
| A new site joins | 0.6 s | 0.6 s |
| A site withdraws a model | requests in flight to it failed | none fails |

- A restarted node knows none of its callers, and only they can dial it. The
  redial supervisor waited for three missed heartbeats. It now checks a silent
  peer at once.
- A service withdrawn while a request is on its way answered `Denied`, a
  verdict on the caller. It now answers `Unavailable`.
- `OrgClient::avoiding` puts a provider last whatever it said of its readiness.
  A charge could not: a site that says it is not ready still ranked below one
  whose last answer was merely out of date.
- Not fixed: a node may announce four changes at once and then one per 10 s
  (`announce_burst`, `min_announce_interval`). A site that withdraws and offers
  models several times within seconds is seen late. Keeping the service up and
  answering "not ready" while a model reloads needs no announcement.

### Packet loss (2026-12-25)

32 answers streaming at once from one site, a chunk every 80 ms, 80 ms round trip,
random loss both ways. The gap between two chunks as the user sees it:

| Loss | p99 before | longest before | p99 now | longest now |
|---|---|---|---|---|
| 0% | 85 ms | 96 ms | 87 ms | 95 ms |
| 1% | 162 ms | 189 ms | 165 to 173 ms | 250 to 257 ms |
| 3% | 280 ms | 501 ms | 183 to 186 ms | 255 ms |
| 10% | 1465 ms | 2183 ms | 233 to 243 ms | 328 to 483 ms |

A site's answers to one ingress share one ordered stream, so a lost packet holds
all of them. The sender acted on a reported hole once. When the resend was lost too,
or a second packet was lost behind the first, it waited for a timeout that doubles.
It now acts on later reports: at once for a packet not resent yet, and after one
timeout for a resend, at most four times per packet. On a congested 20 Mbit/s link
a 4 MB transfer is as fast as before and sends no more.

A stream per call would remove the shared stall, about one round trip per loss. It
is not worth the change at these numbers. `--loss` on the benchmark loses packets
between regions, in ten thousandths.

### A real server behind a site (2026-12-25)

`examples/gpu-federation` can put a server with an OpenAI-style API behind each
site (`server.rs`). Tested against a stand-in, not yet against a GPU.

- **Request size.** A unary or streaming call to a protected service carries at
  most one packet of request, about 8 KB, and each streamed item has the same
  limit. The simulation sent token counts, so it never showed. Requests are now
  duplex calls that upload the body in pieces. On four seeds of the chat
  benchmark this is as fast as before (p95 441 against 528 ms, p99 4,143 against
  4,089, within the usual spread).
- **Estimated wait** (`wait.rs`): requests ahead, times the mean time of the last
  64, over the slots. In a model with long-tailed answers it is right about
  "starts within 2 s" for 87 to 100% of requests. With two slots it is off by 2
  to 3 s on average, with sixteen by under 1 s.
- **Dropped:** playing the queue forward with sampled answer lengths was no more
  accurate, and the client's `max_tokens` was off by 3 to 39 s.
- **Open:** all nodes still run in one process. Sites on separate machines need
  their credentials handed out, which `Org` in the example does in memory.

### Across organizations (2026-12-24)

The plan left this out because the SDK was thought not to express granted
sensing. It does: an `OrgClient` bound with a SENSE grant ranks the issuer's
sites by readiness, with no other change. The live test
`a_partner_takes_the_overflow_and_is_sensed_like_our_own` covers a full site
of ours, a full site of the partner's, and who is billed.

What a federation of several organizations still lacks:

1. **One name for both audiences. Done (owner decision, 2026-12-24).**
   `OrgAccess` was `SameOrg` or `Granted`, and a name can be served once per
   node, so a cluster that lends spare capacity needed two service names.
   `OrgAccess::SameOrgOrGranted` serves both. A call with a grant is held to
   every `CrossOrgGranted` check and one without to every `OwnerDelegated`
   check. Rust only so far: the C, Go, Python and TypeScript bindings do not
   offer it.
2. **Weighing a partner against our own. Done.** Our own ready sites always
   come first, because each organization's sites are ranked separately and
   taken in turn. So a partner could not relieve a queue shorter than the 2 s
   start bound, and a conversation cached at a partner left it as soon as one
   of our sites was ready. (An earlier version of this section claimed the
   opposite, that a partner's idle site beats our queue. It never did.)
   `OrgClient::charging` adds a price in time per provider and ranks all
   organizations together. Without it the order is unchanged.
3. **Placing long prompts at a partner. Done.** Placement read a sensing
   watch, which is own-organization only. It is now a charge instead: the
   closure sees each provider's `estimated_start`, so an idle site is charged
   its reading time and a busy one the slowest reading time. A partner's price
   is added in the same place. `SensingClient::watch` itself is still
   own-organization only.

**Stage 3 — docs. Done.**

- A guide at `web/src/content/docs/guides/gpu-federation.md` and an entry in
  the example list. `bun run check` from `web/`.

**Stage 4 — optional, each needs its own go-ahead.**

- **Done.** An HTTP ingress with an OpenAI-style streaming endpoint, in
  `examples/gpu-federation`. It is its own workspace, like
  `examples/browser-demo/host`: axum is in the SDK's graph only behind
  `rtc-bootstrap`, which brings WebRTC. Clients authenticate with one shared
  key and the call runs under the ingress node's own organization identity,
  so usage records name the ingress, not the end user. Per-caller identity
  belongs to `SERVERLESS_CAPABILITY_INTEGRATION_PLAN.md`, a draft with open
  gates that this does not depend on.
- **Done.** Injected inter-region latency (`--apart-ms`).
- A coalesced watch for more sites than the exact bound.

## Not in this plan

- Cross-organization routing was left out at first; see "Across
  organizations".
- Any change to `AXIS_SCHEMA`, the wire format, or a binding.
- A `net_sdk::inference` module. If Stage 2 shows the composition is worth
  packaging, that is a separate plan, SDK first and bindings forwarding to
  it.
- Gang claims for jobs that span GPU pools. Inference requests here take no
  exclusive claim.
- Hedging or speculative duplicate calls. (Retries before the first token came
  in later; see "When a site vanishes".)

## Decisions for the owner

1. **What a site is.** One Net node per cluster (recommended), or one per
   rack. Per rack multiplies the sensed population and moves Net toward the
   scheduler's job.
2. **Public static facts.** Announce model list and GPU class on the public
   plane (recommended, the capacity view needs it), or keep everything
   owner-private and drop the capacity table from the demo.
3. **Baseline arm.** Both arms on the organization path (recommended), or
   add round-robin over a public service as a third reference. The third arm
   uses a different authorization path, so it compares less cleanly.
4. **Home of the example.** `sdk/examples/` (recommended), or a new
   workspace member if the simulator grows.

## Verification

Per `AGENTS.md`: `cargo check` as the inner loop, the new test binary alone
under nextest with `--no-tests=fail --retries 0`, then the pre-push
checklist once, including `cargo doc -p net-mesh-sdk` with the CI feature
list.
