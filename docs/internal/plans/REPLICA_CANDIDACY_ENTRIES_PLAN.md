# Replica candidacy outside the tag set

## Status

**Proposed 2026-12-24. Nothing here is built; the decisions at the end are the
owner's.** It answers issue 164 of
[`PERF_AUDIT_2026_12_23_FAILURE_MODES.md`](../misc/PERF_AUDIT_2026_12_23_FAILURE_MODES.md).
The first step for that issue, backing off and counting refusals, has landed.
Paths are relative to `net/crates/net/src/adapter/net/` unless they start with
`wire/`. The sizes are calculated from the formats, not measured on a mesh.

## The problem

A node that opens a channel with `Standard` or `ColocationStrict` placement
advertises `dataforts:replica-candidate:<64 hex digits>`. Every replicated blob
chunk is such a channel. That runs into three limits:

1. **The tag cap.** One origin may hold 8,192 tags
   (`MAX_CAPABILITY_TAGS`), tools and services included. Past it the channel
   is not replicated on this node.
2. **The entry size.** Capability parts put all tags of a namespace into one
   entry, so all candidate tags are in the entry `tags`/`dataforts`. A receiver
   takes at most 1 MiB per entry (`ReceiverProfile::NATIVE`), which is about
   11,000 of these tags. Raising the tag cap alone would therefore gain little.
3. **The cost of a change.** An entry is sent again whole when it changes. With
   more channels, each announced change costs more:

   | Channels | Size of the entry | Parts sent per announced change |
   |---|---|---|
   | 100 | 10 KB | 10 |
   | 1,000 | 95 KB | 95 |
   | 8,190 | 778 KB | 773 |

   The announce window (10 s by default) joins changes made close together.
   Each of those announcements goes over every link of the mesh. The audit does
   not list this cost.

Only candidacy grows this way. The `causal:` tag that a replica also announces
is one per node, because all its channels share an origin.

## Proposal: a `candidates` entry kind

Candidacy stays in the signed capability parts, so forwarding, repair, expiry
and keep-alives work as they do now. It leaves the tags.

- **Kind.** `EntryKind(6)`, `candidates`.
- **Buckets.** The entry id is one of 1,024 buckets, the first 10 bits of the
  channel id, as three hex digits. An empty bucket has no entry.
- **Body.** `{"c":"<base64>"}`: the sorted channel ids of the bucket, each cut
  to its first 16 bytes. Bodies are JSON throughout the format, so this one is
  too. Opening a channel resends one bucket.
- **Id length.** Two channels whose ids agree in 128 bits would share their
  candidates. That does not happen by accident, and finding a second name for a
  given channel takes about 2^128 attempts.
- **Budget.** At most 262,144 candidates per origin, about 5.6 MB of bodies.
  They count toward the 8 MiB per origin that receivers already enforce, but
  not toward the tag cap. The emitter checks both and refuses with the existing
  `AnnounceRefused`, so the back-off and the metric keep working.
- **Receiver.** The bucket entries do not go into the fold's union. They feed an
  index from channel id to nodes, which `find_replica_candidates` reads. The
  entries of an origin leave the index when the origin expires or is removed.
- **Re-resolving.** A resolver is keyed on its bucket's change count and on the
  fold's content changes. Today any change anywhere, keep-alives included,
  makes every channel resolve again (the second cost of issue 119).

| Channels | All candidacy of one node | Sent per opened channel |
|---|---|---|
| 8,190 | about 0.2 MB | about 0.2 KB |
| 100,000 | about 2.2 MB | about 2 KB |

## Mixed versions

This is the main risk. Nodes agree on a replica set only because they compute it
from the same data. If some see a candidate and others do not, they choose
different sets, two nodes can lead one channel, and their writes diverge.

An older node ignores the new kind (`EntryError::UnknownKind` is skipped), so it
would miss every candidate that is only in a bucket. Hence two releases:

1. **Release A reads both** and still advertises tags only. Nothing changes on
   the wire.
2. **Release B advertises buckets only.** It must not join a mesh that still has
   nodes older than A which open replicated channels. The release note says so.

Sending both forms does not help. Past the tag cap the older nodes would still
miss candidates, and that is the case this is for.

Leaves do not place replicas, but today they accept entries of every kind. They
have to leave this one out of their `KindInterest`, already in release A: an
ESP32 leaf holds 32 entries per origin, and buckets would take that room. In a
leaf older than A, the buckets of a node can crowd out its tools and services.
Its `node` entry is sent first and lands either way.

## What comes next once the limit is gone

Each replicated channel still has its own runtime, which wakes every 500 ms.
Replicated chunk files stay open. Issue 119 estimates 1.4 cores for 2,560
chunks. So **issue 119 has to be fixed first**, or this only moves the point at
which a node falls over. With both fixed, the next limit is not known and has to
be measured.

For blobs, one replication runtime per store or hash range would go further than
one per chunk. That is a larger change: today a chunk's candidates are the nodes
that opened it, and a node chosen by range would first have to be told that the
chunk exists. This plan does not stand in its way, because a range can be
advertised as a candidate like a channel.

## Alternatives

- **Raise the tag cap.** It runs into the 1 MiB entry at about 11,000 channels,
  and each change costs more the more channels there are.
- **Split the `dataforts` tags into several entries.** This lowers the cost of a
  change, and older nodes understand it. The cap stays. It is a useful stopgap
  if the two releases are far apart.
- **A separate protocol under `0x0E00`.** It would need its own signatures,
  forwarding, repair and expiry, all of which parts already have.
- **A Bloom filter per node.** A false positive puts a node into a set that it
  never serves, and the channel then has fewer copies than configured.

## Steps

1. Issue 119: look the claim up without copying the capability set, and resolve
   again only on content changes.
2. The entry kind, its codec with golden vectors, and the budget.
3. The receiver's index. `find_replica_candidates` reads tags and buckets. The
   leaf leaves the kind out. *Release A ends here.*
4. The emitter, behind a setting that is off by default.
5. On by default, with the release note. *Release B.*

**Proves it:**

- three nodes with factor 2 agree on one set, with candidates in tags, in
  buckets, and in both;
- a node with 10,000 replicated channels is a candidate for the last one;
- opening one channel among 10,000 sends one bucket;
- an origin that expires leaves the index;
- an entry over the budget is refused by the emitter, not by some receivers;
- a leaf that receives buckets still holds the origin's `node` entry;
- a soak with 10,000 channels opened at a steady rate, counting the bytes. The
  emitter starts a new era after 64 revisions (`COMPACT_AFTER_REVISIONS`), which
  sends everything again, so that may need a higher limit.

## Decisions for the owner

1. **Buckets in the capability parts?** Recommended: yes.
2. **Two releases, as above?** Recommended: yes. The alternative is one release
   and a mesh that has to be upgraded at once.
3. **Blobs: replicate per store or range instead of per chunk?** Recommended:
   later, as its own plan, once step 1 is measured.
