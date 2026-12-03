# REPL-07: reconciling divergent replication logs (design note)

## Status

**R7a–R7c implemented 2026-12-02** on branch `repl-07`, with the three decisions below taken as recommended (2026-12-01). R7d, automatic rebuild, is not implemented. Departures from this design are listed in the audit's REPL-07 follow-up round. Drafted 2026-11-29 for slice E4 of [`BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md`](BUG_AUDIT_2026_11_14_REMEDIATION_PLAN.md).

## The defect

RedEX replication has one leader per channel. Replicas pull from it with `SyncRequest { since_seq }` and append what comes back.

A partition can leave a leader on each side, and both keep accepting writes. When the partition heals:

1. **Convergence by length.** The two leaders resolve the conflict by tail length, with the lower node id winning a tie (`replication_runtime.rs`, the dual-leader block in `on_inbound`). The loser becomes a replica.
2. **Catch-up from the frontier.** The new replica asks for `since_seq = its own tail` (`replication_step.rs`, the catch-up arm of `tick`).
3. **Placement-only checks.** `apply_sync_response` checks that the chunk starts at the local tail (`replication_catchup.rs`), and nothing about the events already there.

So, for example:
- side A writes `a0`;
- side B writes `b0, b1`;
- after the heal, B wins and A appends `b1`.

A now holds `[a0, b1]` and B holds `[b0, b1]`. The tails are equal, so nothing ever compares `a0` with `b0`. If the two tails had already been equal at the heal, A would not even request anything. A reader on A sees a history the leader never had, and a later failover to A gives that history to everyone.

Re-checked at `fdf668949`: still present.

## What a fix needs

1. **Detection.** A replica must find out that its log and the leader's disagree somewhere at or below the join point. Today only placement is checked.
2. **A policy.** It must decide what happens to the losing side's entries once detected.
3. **Compatibility.** The replication wire has no cross-language golden vectors, but mixed-version replica sets are possible. A new field must decode as "unknown" from an old peer, not as a mismatch.

## Detection

Three ways to give the two sides something comparable:

| Option | What it compares | Detects | Cost |
|---|---|---|---|
| **D1. Digest at the join point** | Both sides compute a digest of the entry at `since_seq - 1`. The request carries the replica's digest; the leader compares it with its own. | Divergence in that one entry only. `[a0, x1]` against `[b0, x1]` with the join at 2 passes. | A field on `SyncRequest`, and one `read_one` on the leader. No storage change. The entry checksum (xxh3, 28 bits, already stored) can serve as the digest. |
| **D2. Rolling chain digest** | `H(n) = hash(H(n-1), checksum(n))`, kept per entry or rebuilt from a stored anchor. The request carries `H(since_seq - 1)`. | Any divergence in the whole prefix, the Log Matching property Raft gets from terms. | The index or a side file stores `H` per entry, and retention keeps the anchor `H(first_retained - 1)`. A storage format change, which needs a migration for existing persistent files. |
| **D3. Leader epoch per entry** | Each entry records the leadership epoch it was written under. Divergent writers are in different epochs by construction. | Any divergence, plus where it starts: the first entry whose epoch differs. | An epoch has to exist first. Today leadership has no durable term: convergence is by tail length. Adding terms is an election-protocol change. |

**Recommendation: D2.** D1 is cheap, but it reports success on exactly the shape the audit describes, divergence below the join point, so on its own it is not a fix. D3 is the most complete, but it needs durable terms, which is a larger change than this finding warrants. D2 detects every divergent prefix with one extra comparison per request, and keeps the election protocol as it is.

**Equal tails.** A replica that follows a new leader always issues one verifying request at its tail, even with nothing to fetch, so equal tails are checked too. Today an equal-tail replica requests nothing.

## Policy once detected

| Option | Behaviour | Trade-off |
|---|---|---|
| **P1. Quarantine** | The replica stops serving reads and advertising the chain, and reports a typed `Diverged { from_seq }` state (a metric, a log, and the coordinator's role surface). An operator rebuilds it. | Nothing is discarded automatically. The channel loses that replica until an operator acts. |
| **P2. Automatic rebuild** | The replica discards its entries from the first divergent sequence and re-syncs them from the leader. The elected leader's history wins, as in Raft. | No operator step. The losing side's unreplicated partition writes are dropped, by design. This needs a truncate operation on `RedexFile`, for both heap and disk segments, which does not exist today (`skip_to` only moves forward and refuses persistent files). |
| **P3. Fence before writing** | A leader accepts writes only with a quorum of the replica set reachable, so a minority partition cannot write at all. | Prevents divergence instead of repairing it, but changes availability: a minority-side leader becomes read-only. This is the election change D3 needs, so it is out of scope here. |

**Recommendation: P1 now, with P2 as a follow-up.** P1 fixes the correctness defect, a divergent log served as truth, and can be built on D2 without touching storage beyond the digest. P2 adds the truncate operation and the automatic repair. It drops data, so it should be an explicit opt-in (for example `ReplicationConfig::on_divergence = Rebuild`), with quarantine as the default.

**Locating the divergence.** P2, and a useful P1 report, need the first divergent sequence. Under D2 the leader can binary-search with `H` over the retained range: about log₂(n) `SyncRequest` round trips, or one request carrying a few probe points.

## Wire

- **`SyncRequest`.** Gains an optional trailing `prefix_digest: Option<u64>`, `H(since_seq - 1)`. *As built, so does `SyncResponse` (`prev_digest`, the leader's digest below `first_seq`).* A 56-byte frame is the current v0.3 shape, and a longer one carries the digest. An old replica sends none, and the leader skips the check.
- **`SyncNack`.** Gains `Diverged = 6`, with `detail` carrying the leader's digest. A replica that predates the variant fails to decode the NACK and drops it, the same convention REPL-01 used for `EventTooLarge = 5`.
- **Retention.** A request whose `since_seq - 1` is below the leader's first retained sequence is answered with `BadRange`, as today. The replica re-anchors at the leader's first retained entry, using the anchor digest the leader keeps.

## Storage (D2)

- **Index format.** Each index entry gains `H(n)`, 8 bytes, alongside the existing 20-byte entry, or a parallel `.chain` file so the existing index format is untouched. Recommendation: the parallel file. Existing persistent files have none, and it can be built by one scan on open. *As built: the per-entry digests are always rebuilt by that scan; the only stored value is the anchor, the one digest a scan cannot recompute. A persistent file whose prefix was evicted before the sidecar existed has no anchor and is not checked.*
- **Heap segments.** These keep `H` in memory beside the index.
- **Retention.** A sweep records `H(first_retained - 1)` as the anchor before it drops entries.

## Slices

| Slice | Content | Proof |
|---|---|---|
| R7a ✅ `9d3e172a1` (2026-12-02) | The D2 digest: computed on append, rebuilt on open, kept across retention. *As built: only the anchor is stored; per-entry digests are rebuilt on open.* | Two files with the same events have equal `H` at every sequence; one changed event changes every later `H`. Reopening a persistent file rebuilds the same `H`. |
| R7b ✅ `28ce2066b` (2026-12-02) | The wire field and the leader check (a `Diverged` NACK), plus the verifying request on following a new leader. *As built: the response carries the leader's digest too, checked or adopted by the replica; a replica past the leader's tail is diverged.* | The audit's scenario: `[a0]` and `[b0, b1]`, heal, B wins. A is told `Diverged` and does not append `b1`. Also the equal-tail case. |
| R7c ✅ `444b63330` (2026-12-02) | P1 quarantine on the replica: remote reads stop, the advertisement is withdrawn, and the typed state is surfaced. *As built: local readers are not blocked and check `ReplicationChannelStatus::diverged`.* | After `Diverged`, A is absent from `find_chain_holders`; local readers remain available with the diverged status, and the metric is set. |
| R7d (optional, open) | P2: `RedexFile::truncate_from(seq)` for heap and disk, and rebuild behind `on_divergence = Rebuild`. | After the rebuild, A's log is identical to B's, the dropped entries are reported, and a persistent file survives a reopen. |

## Decisions (maintainer, 2026-12-01)

1. **Detection:** D2, the rolling digest.
2. **Policy:** P1 quarantine as the default; P2 automatic rebuild later, as an opt-in.
3. **Storage:** a separate file, not a widened index entry. *As built, it holds only the anchor (`chain`, one per generation).*

## Not in scope

- P3 quorum fencing, and durable leadership terms (D3). Both are election-protocol work.
- Choosing which side's writes *should* survive beyond "the elected leader's": that is policy for P2's caller.
