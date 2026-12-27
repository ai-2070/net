# Exclusive island claims in the SDKs (plan)

## Status

**Done on branch `LZL0/exclusive-claims`, 2026-12-27/28**: the core and the Rust SDK, then C, Go, TypeScript and Python. It builds on the quorum of [`GANG_CLAIM_GUARD_PLAN.md`](GANG_CLAIM_GUARD_PLAN.md).

Decided by the owner: the island's host votes by default, the list of voters belongs to the node's configuration, the wire stays as it is, and exclusive claims are not announced. `ClaimGuard` was to stay as it is; since 2026-12-27 it shares the renewal (`gang/renewal.rs`).

## Why

`reserve_island` and `claim_island` are hints: two nodes that claim before they hear of each other both win, and no tie-break can change that (`no_tie_break` in `net/crates/net/proofs/reservation`). The quorum commit that is exclusive has only one way in, `acquire_step`. That needs the core crate, a workflow, a task, five borrowed folds, a replica set, a reachability handle and a transport.

The user has a job that must not run twice on one resource, on whatever node: a training run on a GPU domain, a writer to a device, a licensed seat. They have a connected node and the criteria they already pass to `claim_island`.

## The API

One call, one object. Nothing in it is an epoch, a ballot, a generation, a workflow or a task.

```rust
let Some(claim) = mesh.claim_island_exclusive(&criteria).await? else {
    return Ok(()); // all taken: try again later
};
match claim.run(train(claim.island(), claim.fencing_token())).await {
    Ok(result) => ..,   // the island was held until the job was done
    Err(lost) => ..,    // the job was dropped
}
claim.release().await?;
```

| Rust | What it does |
|---|---|
| `claim_island_exclusive(&criteria)` | `Ok(Some(claim))`; `Ok(None)`: nothing matched or all of it is taken; `Err(TooFewVoters)`: not known |
| `claim.run(job)` | runs the job, and drops it when the claim is lost |
| `claim.lost()`, `claim.check()` | for a job that `run` cannot stop: a future to select on, and a question to ask between blocking steps. `claim.watch()` has both for another thread |
| `claim.fencing_token()` | a number for the resource, higher for every later holder |
| `claim.release()`, or drop | gives the island back |
| `MeshBuilder::island_voters(ids)` | who votes, if not the island's host |

Three choices make it hard to misuse:

- **It renews itself.** There is no renew call to forget.
- **A loss cannot be read past.** `run` returns a `Result` and has already stopped the job. `release` returns `Err` as well if the claim was lost before, so a caller that ignored everything else still learns it.
- **The claim belongs to the task that renews it**, from the first vote on. A caller cancelled at any point leaves nothing taken.

The same shape in the other languages. In none of them can the SDK stop a job by force, so the signal that a language uses for that carries the loss. A finalizer is only a safety net: it releases the island and says so (a process warning, a `ResourceWarning`, a line in the log). C has none. While a claim is held, no thread of the host language waits: Go and Python ask ten times a second, which does not block, and Node is called back.

| | Claim | Loss | Release |
|---|---|---|---|
| TypeScript | `await mesh.claimIslandExclusive(criteria)`: `ExclusiveIsland \| null` | `await claim.run(async (signal) => ..)` aborts `signal` and rejects with `ClaimLostError` at once; `claim.signal`, `claim.check()` | `await claim.release()`, `await using`. `node.shutdown()` rejects while a claim is held |
| Python | `mesh.claim_island_exclusive([..tags], ..)`: `ExclusiveIsland \| None` | async: `await claim.run(coro)` cancels it and raises `ClaimLostError`; blocking: `claim.check()` raises it, `claim.wait_lost(timeout)` | `with claim:` / `async with claim:`, `claim.release()` |
| Go | `node.ClaimIslandExclusive(ctx, criteria)`: `(claim, found, err)` | `claim.Context()` is cancelled, with `ErrClaimLost` as its cause; `claim.Check()` | `claim.Release()`, which returns `ErrClaimLost` if it was lost |
| C | `net_mesh_claim_island_exclusive(node, criteria_json, &found, &claim)` | `net_island_claim_check(claim)`, `net_island_claim_wait_lost(claim, timeout_ms)` | `net_island_claim_release(claim)`, which says if it had been lost, then `net_island_claim_free(claim)` |

The token is above 2^53, so it is a `bigint` in TypeScript. The builder option is `islandVoters`, `island_voters`, `IslandVoters`, and a list in the node's JSON config in C.

## Who votes

A claim is exclusive if every node asks the same voters. So who they are must not be left to the call.

- **Default: the island's host, alone.** Its id is in the topology record by which every node knows the island, so all nodes agree without any setting. An island is a thing on its host. When the host is down the island is of no use, and that nobody can claim it then costs little. An id belongs to the node that announced it first, for as long as it keeps announcing it (`IslandTopologyFold`). The price: a restart of the host's node ends the claim (30 s of abstention are longer than the 20 s of a hold), also when the island itself went on working.
- **`island_voters`: a fixed list** for the whole mesh, for resources that outlive a node or for hosts that restart often. More than half have to answer. It has to be the same on every node; votes carry no trace of the set, so a wrong list is not noticed. Add or remove one voter at a time, on all nodes, and wait 30 s: the majorities of the old and the new list then have a voter in common. Replacing a voter in one step does not have that property.

Every node votes; nothing has to be switched on. A claimant needs a session with the voters, as a voter accepts a proposal from the proposer's own session only. A node that has just started abstains for 30 s, because it may have forgotten a holder.

## Time

| | |
|---|---|
| A voter holds the island for the holder | 30 s after its vote (`ACTIVE_LEASE`) |
| The holder counts on it | 20 s after it *asked* for the votes of a majority (`EXCLUSIVE_HOLD`) |
| Renewal | every 10 s; without a majority again 0.5 s after the round, which takes up to 2 s |

So a holder that is cut off stops within 20 s, and at least 10 s before anybody else can have the island. After a crash the island is free within 30 s.

Votes are single datagrams, so a round without a majority proves nothing, and the workflow's `ClaimGuard` used to give up at the first one. At 1% loss, with three remote voters, about one round in 800 has no majority, and a job of an hour has 360 rounds: a third of such jobs would be stopped for nothing. So the round is repeated while the holder still holds, and nothing is withdrawn meanwhile.

## What the caller sees when it fails

| What happens | The caller sees |
|---|---|
| Another node, or another claim of this one, has the island | `Ok(None)`, after the other matches were tried |
| This node or a voter knows of an ordinary reservation | `Ok(None)` |
| Too few voters reachable, or freshly started | `Err(TooFewVoters { island, answered, needed })`, after 2 s at most for each island tried, or for all of them with a fixed list |
| Three or more claimants split the votes of a fixed list | `Ok(None)` for all: try again. Cannot happen with one voter |
| Cut off, or the majority is gone | `ClaimLost(NoMajority)` within 20 s |
| The voters gave it up, for instance after the process was paused | `ClaimLost(Refused)` or `(NoMajority)` when the process runs again |
| The node is shut down with a claim | `ClaimLost(Shutdown)`; the island stays taken for up to 30 s |
| The datagram of a release is lost | nothing; the island stays taken for up to 30 s |

## What is guaranteed, and what is not

While `check` says `Ok`, no other node holds the island, if

- every node names the same voters,
- the voters keep to the protocol: of three, a single one that votes for everybody is enough for two holders, and
- the monotonic clocks of the holder and the voters run at the same speed, to within a third.

Wall clocks decide only whether a claim is possible: a voter refuses a reservation that was signed more than 60 s ago, and an epoch more than a day ahead.

Not covered, between two looks at the clock:

- **A paused process or a blocked thread** learns of the loss when it runs again. `run` does not poll the job after that. What the job had sent before can still arrive.
- **A suspended machine** whose monotonic clock stood still (Linux) counts on the island for up to 20 s more after it wakes up.
- **Work that has left the job**: a spawned process, a kernel that runs on the GPU. The job has to stop it when it is dropped. The 10 s are for that.
- **A changed voter list**, as above.

For these there is the **fencing token**. The caller hands it to the resource with each request, and the resource refuses one below the highest it has seen. The token is the epoch of the commit. Voters refuse an epoch that is not above the last one they accepted, so it rises from holder to holder. A term that the holder raises later is above its own token, and below that of the next holder. A restarted voter forgets, and then only the claimants' wall clocks order the tokens. As it also abstains for 30 s, clocks that agree within 20 s are enough.

## What changed in the core

No frame and no announcement changed.

- `gang/renewal.rs`: the clock and the rounds of a claim, for `ExclusiveIsland` and `ClaimGuard`. `ClaimGuard` does not sit on `ExclusiveIsland`, because it has no node: it borrows folds and a key, is given its voters, works over any `ClaimPipeline`, and renews on the task that runs the step.
- `gang/exclusive.rs`: the guard and the task that renews. It uses `commit_active`'s votes, fences and frames. `commit_reserved` (commit, one retry above a later term, give the reserve back) moved out of `GangClaimPipeline`, which uses it too.
- `FenceLedger::accept` refuses an epoch equal to the last one, unless it is the same proposal again. Before, a second holder could have the first one's epoch, which is no fencing number. A withdrawn proposal does not come back either, when its last renewal arrives after the withdrawal.
- A voter refuses an epoch more than a day ahead of its clock. Before, one proposal at the top of the range left no higher epoch to anybody.
- A renewal carries a newly signed reservation, so a voter that restarted takes part again. That alone was not enough, which `a_restarted_voter_takes_part_again` showed: the voter could ack another claimant first, which got no majority, but left the voter's term above the holder's. It then refused every renewal, and the loss of a second voter ended the claim. After a refusal the holder now asks at a higher term, a second's worth of terms above its own, the reported one and the clock: other claimants take their terms from the clock, or go one above the highest they know, and would otherwise be ahead again. It stays an hour below the highest term that voters accept, which is a day ahead of their clocks: above that all of them would refuse, and a peer can bring a restarted voter close to it (`a_term_near_the_limit_does_not_end_a_claim`). With a voter beyond that, the claim keeps its term and goes on with the others. It also asks a voter that refused up to ten times more, 0.5 s apart, as the voter can hold the other's ballot for the moment until that is withdrawn. The token does not change.
- `MeshNodeConfig::island_voters`.

## Left out

- **Waiting for an island.** `Ok(None)` and a retry by the caller, as for `claim_island`.
- **Several islands at once** (a gang), and a resource that no node publishes as an island.
- **Making `reserve_island` respect exclusive claims** on other nodes. A claim is not announced, so use one kind for an island.
- **A check that all nodes have the same voters.** It needs a field in the vote: a wire change.
- **Exclusive claims by readiness** (`claim_island_sensed`).
