# Live load for large GPU federations

Status: agreed, 2026-12-25; step 1 and the limits of step 2 done. Follows `GPU_FEDERATION_PLAN.md`.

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
2. **Raise the limits, then sense pools.**
   - An operator may give every model its own pool, so 20x50 can mean 1,000 pools. An ingress has to watch at least 4,096 pool and site pairs and 512 models. Find what else grows with that number before raising it.
   - A site declares its GPU pools and which models each serves. A call for a model is ranked by its pool's wait. Models that share a pool then share one update. The model-to-pool map rarely changes, so it goes in the normal private announcement.
   - An ingress watches only the pools of models it is asked for, and stops when they go unused.
3. **Send what is loaded with the pool's wait:** loaded, loading or cold per model, as a compact set. The announcement carries each model's usual load time. "Loading" lets other ingresses wait for that copy instead of starting another.
4. **Correct for what an update cannot know yet:**
   - An ingress adds the calls it placed since a site's last update to that site's wait.
   - A call carries the wait it was chosen for. A site whose real wait is much longer says so at once, and the ingress picks again. A wrong choice then costs one round trip, not a queue.
   - Every answer brings the site's current wait back with it.
5. **Never degrade silently.** Past a limit, calls still go out, and the ingress reports which pools it cannot see.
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

So a pool per model works at full size, and pools as the unit is what shared pools still need: seven times the updates for the same requests.

## Care needed

- **Partners.** A partner granted one model may see that pool's wait, which it can see today, but not which other models are loaded.
- **Lost updates.** One datagram each, repaired by the next sample. Measure at 1 to 3% loss before adding resends.
- **Wire format.** Steps 2 to 4 change it.

## Done when

- 20x50 comes up in under 10 s with every pool visible.
- Updates per second follow the pools whose load changed, not the models. This holds for shared pools and for one pool per model.
- An idle pool costs no more than its regular sample.
- p95 to first token at 20x50 is within 10% of 20x5 at the same load per site.
- With three ingresses sending bursts, fewer requests queue at a busy site while another is idle.

## Not in this plan

- **Batched signatures.** `SENSING_ATTESTATION_BATCHING_PLAN.md` found them not worth it with today's signatures, and shared pools need fewer. Look again if one pool per model makes signing or checking a bottleneck.
- **Zero staleness.** An update from 80 ms away is 40 ms old on arrival. Step 4 makes a wrong choice cheap instead.

## Decided, 2026-12-25

1. **Pools are the unit, and one pool per model has to work at full size.** So the limits go up as well.
2. **A cold model is loaded only when that is quicker:** when the wait at every site that has it loaded is longer than the load time.
