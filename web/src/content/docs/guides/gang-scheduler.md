---
title: Claiming a Contended Resource
description: "Some resources can't be shared. A GPU NVLink domain, an accelerator slot, a licensed seat — one holder at a time, and two nodes that both believe they hold it is a corruption bug,"
---

# Claiming a Contended Resource

Some resources can't be shared. A GPU NVLink domain, an accelerator slot, a
licensed seat — one holder at a time, and two nodes that both believe they hold
it is a corruption bug, not a performance problem.

The gang-claim scheduler is the surface for that: publish what you have, match
what you need, and claim it. A claim keeps out every node that has heard of it,
but it is not a lock: read [what it does not guarantee](#what-this-does-and-does-not-guarantee)
before you start work that must not run twice. It is deliberately _not_ a job
scheduler — it decides **who holds a resource**, and stops there.
What runs once you hold it is the [task lifecycle](/docs/guides/task-lifecycle).

## Islands and units

An **island** is a co-located pool of exclusive **units**. The motivating case
is a GPU NVLink domain — eight H100s that are only useful together — but nothing
in the model is GPU-specific. GPU-ness rides on ordinary capability tags
(`gpu:h100`, `model:<hex>`), the same tags [capability
discovery](/docs/concepts/capabilities) already uses.

The exclusivity boundary is the island, not the unit. You claim the whole
island or you don't claim it.

## Publish what you have

A node advertises its islands into the island fold:

```rust
use net_sdk::gang::{IslandRecord, UnitSet};

let peers = mesh
    .publish_island_topology(IslandRecord {
        id: 0xD0,
        units: UnitSet::new(vec![0, 1, 2, 3, 4, 5, 6, 7]),
        host: 0, // overwritten with this node's id
        capabilities: vec!["model:a1".into()], // resident tags
        load: 0.1,
        p50_latency_us: 800,
    })
    .await?;
```

```typescript
const peers = await node.publishIslandTopology({
  id: 0xd0n,
  units: [0, 1, 2, 3, 4, 5, 6, 7],
  capabilities: ['model:a1'], // resident tags
  load: 0.1,
  p50LatencyUs: 800,
});
```

```python
peers = node.publish_island_topology(
    0xD0,                      # island id
    [0, 1, 2, 3, 4, 5, 6, 7],  # units
    ["model:a1"],              # resident tags
    0.1,                       # load
    800,                       # p50 latency, microseconds
)
```

```go
peers, err := node.PublishIslandTopology(net.IslandRecord{
	ID:           0xD0,
	Units:        []uint32{0, 1, 2, 3, 4, 5, 6, 7},
	Capabilities: []string{"model:a1"}, // resident tags
	Load:         0.1,
	P50LatencyUs: 800,
})
```

The call returns the number of peers the record was sent to. The host is always
the publishing node. `load` and the p50 latency are live values, so publish
again on each heartbeat to refresh them.

Publishing is how a resource becomes claimable by anyone. A node that never
publishes is invisible to matching, including its own. Matching also filters
hosts by their announced capability tags, so the host announces `gpu:h100`
through ordinary [capability announcement](/docs/concepts/capabilities) as well.

## Match what you need

Matching is read-only — it tells you what _could_ be claimed, in preference
order, and takes no lock:

```rust
use net_sdk::gang::{
    CapabilityFilter, CapabilityQuery, MatchCriteria, NumericFilter, SelectionPolicy,
};

let criteria = MatchCriteria {
    capability: CapabilityQuery::Composite(CapabilityFilter {
        tags_all: vec!["gpu:h100".into()],
        ..Default::default()
    }),
    numeric: NumericFilter {
        min_units: 8,                      // the whole NVLink domain
        max_load: Some(0.7),               // live load, 0.0..=1.0
        max_p50_latency_us: Some(2_000),
        ..Default::default()
    },
    selection: SelectionPolicy::LeastLoaded,
    prefer_capability: None,
};

let candidates = mesh.match_islands(&criteria);
```

```typescript
import type { IslandCriteria } from '@net-mesh/sdk';

const criteria: IslandCriteria = {
  tagsAll: ['gpu:h100'],
  minUnits: 8, // the whole NVLink domain
  maxLoad: 0.7, // live load, 0.0..=1.0
  maxP50LatencyUs: 2_000,
  selection: 'least_loaded',
};

const candidates = node.matchIslands(criteria); // bigint[]
```

```python
candidates = node.match_islands(
    ["gpu:h100"],
    min_units=8,               # the whole NVLink domain
    max_load=0.7,              # live load, 0.0..=1.0
    max_p50_latency_us=2_000,
    selection="least_loaded",
)
```

```go
maxLoad := float32(0.7) // live load, 0.0..=1.0
maxP50 := uint32(2_000)

criteria := net.GangCriteria{
	TagsAll:         []string{"gpu:h100"},
	MinUnits:        8, // the whole NVLink domain
	MaxLoad:         &maxLoad,
	MaxP50LatencyUs: &maxP50,
	Selection:       "least_loaded",
}

candidates, err := node.MatchIslands(criteria)
```

Rust builds the core `MatchCriteria` directly. TypeScript and Go take one flat
criteria value, and Python takes the same fields as keyword arguments after the
required host tags. The result is a list of island ids, best first, and it is
empty when nothing matched.

The numeric axes are **live**, not static inventory: the load and p50 latency
limits filter on what the island is doing right now. The host tags (`tags_all`)
say which hosts qualify. To require _resident_ capabilities on the island
itself — a warm `model:<hex>` that lets you skip a cold load — use `require_all`
or `require_any` (`requireAll` in TypeScript, `RequireAll` in Go; fields of
`NumericFilter` in Rust).

### Selection policy is a scheduling decision

The selection policy is the knob that decides what your cluster looks like under
load, and the four options make different trade-offs. Rust spells them as
`SelectionPolicy` variants; TypeScript, Python and Go pass the `selection`
string shown in parentheses.

- **`LeastLoaded`** (`"least_loaded"`, the default) — spread. Lowest-load island
  first, island id ascending as a deterministic tie-break.
- **`Pack`** (`"pack"`) — consolidate. Most-loaded-but-still-passing island
  first, so whole islands stay idle and claimable by a future large gang. Pick
  this when big gangs matter more than tail latency.
- **`LoadBand(f32)`** (`"load_band"`) — aim for a load level. Avoids both
  stone-cold islands (cold-start cost) and near-saturated ones (tail-latency
  cliff). Note it is a **tuple** variant in Rust —
  `SelectionPolicy::LoadBand(0.6)`, not a struct variant with a named `target`
  field. TypeScript, Python and Go pass the target as a separate flat field
  instead (`loadBandTarget`, `load_band_target`, `LoadBandTarget`), and it
  defaults to `0.5` when omitted.
- **`LowestId`** (`"lowest_id"`) — deterministic. Lowest island id that passes,
  ignoring load entirely. Useful when you want reproducible placement across
  runs rather than balanced placement.

## Claim it

`claim_island` (`claimIsland` in TypeScript, `ClaimIsland` in Go) runs the match
and reserves the first available result in one call:

```rust
let held = mesh.claim_island(&criteria, until_unix_us).await?;

match held {
    Some(island) => { /* ours until `until_unix_us`, as far as this node knows */ }
    None => { /* nothing matched, or every match was contended */ }
}
```

```typescript
const untilUnixUs = BigInt(Date.now()) * 1000n + 60_000_000n;
const island = await node.claimIsland(criteria, untilUnixUs);

if (island !== null) {
  // ours until `untilUnixUs`, as far as this node knows
} else {
  // nothing matched, or every match was contended
}
```

```python
island = node.claim_island(["gpu:h100"], until_unix_us, min_units=8, max_load=0.7)

if island is not None:
    ...  # ours until `until_unix_us`, as far as this node knows
else:
    ...  # nothing matched, or every match was contended
```

```go
island, found, err := node.ClaimIsland(criteria, untilUnixUs)
if err != nil {
	return err
}
if found {
	// ours until `untilUnixUs`, as far as this node knows
} else {
	// nothing matched, or every match was contended
}
```

The deadline is wall-clock time in microseconds since the Unix epoch. In
TypeScript it and the island id are `bigint`.

The reservation is time-bounded on purpose. A holder that crashes does not
strand the island forever — the claim expires. To hold it longer, reserve the
same island again with a later deadline before the current one passes; the
holder's own reserve extends the claim. Release explicitly when you're done:

```rust
use net_sdk::gang::ClaimOutcome;

match mesh.release_island(island).await? {
    ClaimOutcome::Won => { /* released */ }
    ClaimOutcome::Lost => { /* we weren't the holder — someone else took it */ }
}
```

```typescript
const outcome = await node.releaseIsland(island); // 'won' | 'lost'

if (outcome === 'lost') {
  // we weren't the holder — someone else took it
}
```

```python
outcome = node.release_island(island)  # "won" or "lost"

if outcome == "lost":
    ...  # we weren't the holder — someone else took it
```

```go
outcome, err := node.ReleaseIsland(island) // "won" or "lost"
if err != nil {
	return err
}
if outcome == "lost" {
	// we weren't the holder — someone else took it
}
```

A lost outcome (`ClaimOutcome::Lost` in Rust, the string `"lost"` elsewhere) is
not an error. It's the compare-and-swap telling you your view was stale: someone
else holds the island, and the correct response is to re-run the match pipeline
and try elsewhere, not to retry the same island.

## Hold it exclusively

For work that must not run twice, such as a training run or the only writer to a
device, there is `claim_island_exclusive`. It takes the same criteria,
and returns an island that no other node holds:

```rust
let Some(claim) = mesh.claim_island_exclusive(&criteria).await? else {
    return Ok(()); // nothing matched, or all of it is taken
};

let job = train(claim.island(), claim.fencing_token());
match claim.run(job).await {
    Ok(result) => { /* the island was ours until the job was done */ }
    Err(lost) => { /* the job was stopped */ }
}

claim.release().await?;
```

```typescript
const claim = await node.claimIslandExclusive(criteria);

if (claim !== null) {
  try {
    // `signal` is aborted when the claim is lost, and `run` rejects.
    await claim.run((signal) => train(claim.island, claim.fencingToken, signal));
  } finally {
    await claim.release();
  }
}
```

```python
claim = node.claim_island_exclusive(["gpu:h100"], min_units=8, max_load=0.7)

if claim is not None:
    with claim:                    # releases it, and raises if it was lost
        for step in steps:
            claim.check()          # raises ClaimLostError when it is lost
            step(claim.island, claim.fencing_token)
```

```go
claim, found, err := node.ClaimIslandExclusive(ctx, criteria)
if err != nil || !found {
	return err // not found: nothing matched, or all of it is taken
}
defer claim.Release()

// The context is cancelled when the claim is lost.
if err := train(claim.Context(), claim.Island(), claim.FencingToken()); err != nil {
	return err
}
return claim.Release() // an ErrClaimLost if it was lost before
```

`run` drops the job when the claim is lost, in Rust, and in Python
`await claim.run(coroutine)` cancels it. TypeScript, Go and a Python thread cannot be
stopped from outside: the job has to follow the signal or the context, or call
`check()` between its steps.

The claim renews itself, so there is no deadline to pass. If the node is cut
off, the loss is told within 20 seconds, and at least 10 seconds before another
node can have the island: that is the time to stop in. After a crash the island is
free within 30 seconds.

**Who decides** is the island's host, which needs no setting. If the host restarts,
the claim ends. To survive that, name an odd number of nodes that vote, with
`MeshBuilder::island_voters` (`islandVoters` in TypeScript, `island_voters` in
Python and C, `IslandVoters` in Go), the **same on every node** of the mesh: two
nodes with different voters can both win. A node that has just started does not vote for
30 seconds, and until enough do a claim fails with `TooFewVoters`
(`TooFewVotersError` in TypeScript and Python, `ErrTooFewVoters` in Go).

**What the claim cannot do** is take back what the job has already sent. A process
that was paused may have a request on its way that arrives after the next holder
has started. Hand the fencing token to the resource with every request, and let it
refuse a token lower than the highest it has seen: the token rises with every
holder.

Ordinary reservations do not see exclusive claims, so use one or the other for an
island. C has the same with `net_mesh_claim_island_exclusive`, see
[Memory and Threading](/docs/sdk/c/memory-and-threading).

## What this does and does not guarantee

**Atomic in one node, not across nodes.** The claim is a compare-and-swap
against this node's reservation fold. Two nodes that claim the same island
before they hear of each other, at the same moment or on two sides of a
partition, both win. Neither is told, also not when the partition heals, and as
long as both renew in time each goes on believing that it holds the island. It
ends when one of them releases it or lets its deadline pass.

There is no tie-break, because every one can be cheated: whatever it compared, a
peer could choose its numbers so as to take an island that another node already
holds. If two holders are unacceptable for your resource, a bare claim is the
wrong primitive: use an [exclusive claim](#hold-it-exclusively).

**Local view, converging.** Matching and claiming read _this node's_ folds. A node sees its own announced capabilities and published islands
immediately; peer-hosted islands appear only once their announcements converge
over the mesh. On an isolated node, only self-hosted islands match — which is
also why an empty match result on a freshly-started node usually means "not
converged yet", not "nothing exists".

**Advisory discovery.** Matching tells you who _can_, and holds nothing. Only a
claim keeps others away, once they have heard of it. Nothing stops a peer that
ignores the scheduler entirely from using its own hardware.

## Where to go next

- [Task lifecycle](/docs/guides/task-lifecycle) — what runs on a held island,
  and how its state survives a restart.
- [Capabilities](/docs/concepts/capabilities) — the tag and filter model
  matching is built on.
- [Daemons and placement](/docs/guides/daemons-and-placement) — for work that
  should be _placed_ rather than claimed.
