# Live load for large GPU federations

Status: agreed, 2026-12-25; steps 1 to 3, the arrival check of step 4, and step 5 done. Follows `GPU_FEDERATION_PLAN.md`.

**Goal:** 10 to 20 sites, 20 to 50 models each and a few ingresses, with load pushed as it changes.

## Sensing is the fast lane

It already does what a fast lane needs, so this plan extends it and adds no second channel.

- **Small updates:** one capability, its status and its wait. Never the node description.
- **Push on change:** a status change or a 50 ms move goes at once, at most every 50 ms per stream. The rest waits for the next sample.
- **Watchers only:** one signature per update, sent to the nodes that registered for it.
- **Order and expiry:** a boot counter and a sequence number reject old values. A silent site turns unknown.
- **Access:** only the organization's members, or a partner holding a `SENSE` grant.

## What is missing

Measured with simulated sites and three ingresses, every model on every site:

- **Limits.** 200 model and site pairs work. 500 and 1,000 get stuck at about 256 per ingress (`MAX_LEASED_INTERESTS`). 70 models get stuck at 64 (`MAX_HANDLES_PER_FAMILY`).
- **Repetition.** Models share GPUs, so each change is signed once per model: about 2,850 updates a second for 100 requests a second at 4 sites with 50 models.
- **No loaded state.** A cold model may take far longer to load than any queue takes to clear.
- **Herding.** An ingress counts its own open calls only to break near ties, and never sees another ingress's until the next update.

## Steps

1. **Put the scale test in the repo:** start time, updates per second, CPU and time to first token at 4x2, 10x20, 20x20 and 20x50, with one pool per site and with one pool per model. Everything below is judged by it.
2. **Raise the limits, then share signatures.** Done.
   - An operator may give every model its own pool, so 20x50 can mean 1,000 pools. An ingress can watch 4,096 pairs and 512 models.
   - Updates going to the same watchers at the same time share one packet and one signature, up to 16 at a time. This replaces sensing pools as units, which the first version of this plan had: it needs no model-to-pool map, and it also helps when every model has its own pool.
   - Still to do: an ingress stops watching models nobody asks for.
3. **Rank cold models by their load time.** Done. Each model keeps its own wait, and that includes loading, so no separate loaded state is sent. A site that is not ready says when it could start, and with no site ready the soonest is tried first. So a request waits for a copy that is already loading when that is sooner than loading another, and the format of an update did not change.
4. **Correct for what an update cannot know yet:**
   - An ingress adds the calls it placed since a site's last update to that site's wait.
   - A call carries the wait it was chosen for. A site whose real wait is much longer says so at once, and the ingress picks again. A wrong choice then costs one round trip, not a queue. Done, in the example: more than a round trip and 50 ms longer counts, and the last attempt takes any wait.
   - Every answer brings the site's current wait back with it.
5. **Never degrade silently.** Done. Past a limit, calls still go out, the node logs a warning for each model with sites it cannot watch, and `SensedProvider::is_watched` says which. `--fleet 10x420` goes past it: 12,288 of 12,600 pairs seen, 312 reported.
6. **Later: partial announcements to watchers.** Announcements already travel in parts, and a peer is sent only the parts it lacks. But every peer gets every part and skips what it does not want. Let a peer say what it wants, so the sender can skip it.

## Baseline

`--fleet`, release build, one Mac, 5 requests a second for each site. "Seen" counts the site and model pairs all three ingresses have a verdict for.

- **10x20, shared pools:** sees 600 of 600 in 2.1 s. 200 updates a second idle, 1,737 loaded. p95 30 ms.
- **20x20, shared pools:** sees 768 of 1,200, which is 256 for each ingress. 324 idle, 2,752 loaded. p95 28 ms.
- **20x50, a pool per model:** sees 768 of 3,000. 565 idle, 755 loaded. p95 30 ms.

No watch was refused in any of them, so nothing says that pairs are missing. The load is light, so not seeing them does not show in the latency yet.

## With the limits raised

An ingress may now watch 4,096 pairs and hold 512 handles. A site still keeps at most 512 rows for any one peer. Same runs as the baseline:

- **20x20, shared pools:** sees 1,200 of 1,200 in 1.2 s. 400 updates a second idle, 3,216 loaded. p95 27 ms.
- **20x50, a pool per model:** sees 3,000 of 3,000 in 2.2 s. 999 idle, 1,129 loaded, 0.94 cores for all 23 nodes. p95 29 ms.
- **20x50, shared pools:** sees 3,000 of 3,000 in 2.1 s. 995 idle, 7,896 loaded, 2.14 cores. p95 27 ms.

## With shared signatures

- **20x20, shared pools:** 47 signatures a second idle, 318 loaded for 3,178 updates. 0.53 cores, was 1.65.
- **20x50, a pool per model:** 100 idle, 362 loaded for 1,194 updates. 0.57 cores, was 0.94.
- **20x50, shared pools:** 100 idle, 819 loaded for 8,185 updates. 1.01 cores, was 2.14.

All pairs seen as quickly as before, and p95 is 29 to 30 ms.

## With the check on arrival

`--fleet 10x1 --busy`, 10 sites of 4 slots, 3 ingresses 40 ms away, random arrivals, two seeds of 40 s. Both arms get the same requests. p95 / p99 to first token, and the share that queued:

- **70% busy:** 176 / 543 ms and 5.6% became 105 / 339 ms and 2.9%. Second seed: 75 / 236 and 1.6% became 104 / 106 and 0.4%.
- **80% busy:** 539 / 1,431 ms and 17.4% became 282 / 668 ms and 11.2%. Second seed: 296 / 683 and 9.5% became 140 / 279 and 3.4%.
- **90% busy:** 1,206 / 1,929 ms and 51.6% became 794 / 1,236 ms and 49.0%. Second seed: 1,021 / 1,830 and 35.1% became 752 / 1,103 and 31.7%.

The chat benchmark does not change: few requests there meet another ingress's.

## Care needed

- **Partners.** A partner granted one model may see that pool's wait, which it can see today, but not which other models are loaded.
- **Lost updates.** One datagram each, repaired by the next sample. Measure at 1 to 3% loss before adding resends.
- **Wire format.** Step 2 changed it: older nodes cannot read these updates, nor newer ones theirs. Step 4 did not: the check is in the example's own messages.
- **Relays.** A relay that passes on one update of a batch sends up to 15 digests of 32 bytes with it. Ingresses connect to sites directly, so this only affects other uses.

## Done when

- 20x50 comes up in under 10 s with every pool visible.
- Signatures per second follow the pools whose load changed, not the models. This holds for shared pools and for one pool per model.
- An idle pool costs no more than its regular sample.
- p95 to first token at 20x50 is within 10% of 20x5 at the same load per site.
- With three ingresses sending bursts, fewer requests queue at a busy site while another is idle.

## Not in this plan

- **Zero staleness.** An update from 80 ms away is 40 ms old on arrival. Step 4 makes a wrong choice cheap instead.

## Decided, 2026-12-25

1. **One pool per model has to work at full size.** So the limits went up, and signatures are shared by watcher, not by pool.
2. **A cold model is loaded only when that is quicker:** when the wait at every site that has it loaded is longer than the load time.
