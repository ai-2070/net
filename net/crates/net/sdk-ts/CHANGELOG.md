# Changelog

Notable changes to `@net-mesh/sdk`.

This file records what a TypeScript or JavaScript consumer has to do
differently. The full per-release story for the whole system lives in the
crate's release notes (`net/crates/net/docs/releases/`); this is the subset
that reaches this package's public surface.

`@net-mesh/sdk` and `@net-mesh/core` are released together and must be
upgraded together — the SDK is a thin typed layer over the native binding, so
a version skew shows up as a missing method at the call site rather than at
install time.

## Unreleased

### Changed

- **Capability parts are on by default** (the transition release). A
  node announces its capabilities as signed entry parts, so a set larger
  than one packet is announced instead of refused, and still sends the
  whole-set announcement beside them while it fits one packet. Pass
  `capabilityParts: false` for the one-packet announcement of earlier
  releases (refused when it does not fit). The next breaking release
  removes the whole-set form.

- **`EventStream.stop()` takes effect at once.** It used to be checked only
  before each poll, so the rest of a fetched batch, and the whole response of
  a poll in flight, were still yielded after `stop()`. Now nothing is yielded
  after it. Typed and channel streams inherit this.
- **`EventStream.cursor` never moves past an event not yet yielded.** It used
  to move past a fetched batch before the batch's first event was yielded, so
  a stream stopped or broken out of partway through a batch resumed after it
  and lost the rest. It now moves as the batch's last event is yielded; a
  stream resumed from a mid-batch `cursor` re-delivers that batch, the events
  already yielded included (at-least-once).
- **`RedexFile.sync()` and `RedexFile.close()` return `Promise<void>`.** The
  native methods were always asynchronous (the fsync runs off the event loop);
  the wrappers returned `void` and dropped the promise, so `await file.sync()`
  waited for nothing and a failed fsync surfaced as an unhandled rejection.
  Await them. A reopen after `await file.close()` no longer races the closing
  handle.
- **`persistStore`'s `flush()` returns `Promise<boolean>` and `close()`
  returns `Promise<void>`.** A snapshot counts as saved, and `flush()` resolves,
  only once its fsync is done; a failed write or fsync rejects (interval ticks
  still go to `onError`). Snapshots run one at a time. A failed final snapshot
  rejects `close()` and leaves it open, interval saves included, so it can be
  retried; a flush queued behind a successful `close()` writes nothing.
  **Breaking for JavaScript callers:** `flush()` used to return its `boolean`
  synchronously, so `if (saving.flush())` now tests a Promise, which is always
  truthy (TypeScript flags this only in some positions). Write
  `if (await saving.flush())`. In a world `regionHandoffs` `persist` hook, write
  `persist: async () => { await saving.flush(); }`: the old
  `() => { saving.flush(); }` returned before the snapshot was durable.
- **`evaluatePredicate` value leaves test every value under a key.** A key
  can carry several values (`software.runtime.python=3.10` and `=3.12`).
  `equals`, the numeric, semver and string leaves read only the first value
  and could reject a capability set the substrate matches, depending on tag
  order. They now match when any value satisfies the leaf, as in Rust. The
  trace and debug-report helpers share the change.
- **Numeric predicates refuse JavaScript-only number syntax.** A tag or
  metadata value written `0x100`, `0o777` or `0b1111111` is no longer read
  as a number; Rust's `f64` parse refuses it, so a numeric leaf on it is
  false, as in the substrate. Decimal, exponent, `inf` and `nan` forms are
  unchanged.
- **Semver predicates compare components exactly, up to `u64::MAX`.**
  Components were JavaScript numbers, so versions past 2^53 could compare
  equal when they differ (`9007199254740992.0.0` passed `semverAtLeast`
  `9007199254740993.0.0`). A component past `u64::MAX` now makes the version
  unparseable, and the leaf false, as in Rust. Ordinary versions are
  unaffected. A component with more than 20 significant digits is refused
  before it is converted, so a peer announcing a huge digit string costs a
  length check, not a big-integer parse; leading zeros still parse.
- **`tagFromString` keeps an empty axis key or value as an axis tag.**
  `hardware.cpu_cores=` is now `{ kind: 'axisValue', value: '' }`, and
  `hardware.` is `{ kind: 'axisPresent', key: '' }`, as in the substrate's
  parser; they used to be `legacy` tags. So `validateCapabilities` reports an
  empty typed value as a `type_mismatch` error, not a `legacy_tag` warning,
  and `isReportValid` refuses it. An empty key is an `unknown_key` warning.

### Added

- **Capability snapshots with a `complete` flag** (capability parts):
  `MeshNode.capabilitiesOf(nodeId)` returns a peer's discovered set as
  `{ nodeId, tags, metadata, complete }` (or `null`), and
  `findCapabilities(filter)` returns one per `findNodes` match. `complete`
  is `false` only for a peer announcing as capability parts whose current
  era has not fully arrived.
- **Three-valued predicate evaluation:** `evaluatePredicatePartial(pred,
  tags, metadata, complete)` returns a `Truth` (`'true' | 'false' |
  'unknown'`) matching the substrate's `Predicate::evaluate_partial`; on an
  incomplete set a miss is `'unknown'`, so a negated predicate cannot match
  a peer whose entry has not arrived. `snapshotMatches` / `filterSnapshots`
  admit only `'true'` and never a peer with no snapshot (the eligibility
  floor). Pinned by `tests/cross_lang_capability/predicate_eval_partial.json`.
- **`capabilityParts`** on `MeshNodeConfig`: announce as signed entry parts,
  so a set larger than one packet can be published (on by default; see
  above).

### Changed

- **A refused announce throws the typed refusal.** `announceCapabilities`
  on a set over a budget (the tag caps, one packet with capability parts
  off, or an entry / the per-origin budget with them on) now throws an
  `Error` whose message is `announce_refused:<kind>: <message>` instead of
  `capability: connection error: …`; `announceRefusalKind(err)` returns the
  kind (`too_many_tags`, `tag_too_long`, `too_many_blob_heat_tags`,
  `over_one_packet`, `not_entries`, `entry_too_large`,
  `over_origin_budget`). Code matching the old message text must match the
  kind instead. Nothing was changed by the refused announce.

### Added

- **`meshStoreTransport` discovers too:** `announce(tags)`, which replaces
  this node's announced tags, and `query(tag)`, which lists the nodes that
  announced it, in the browser node's descriptor shape. So a native node can
  host world regions and run `joinWorld`. A descriptor carries only the tag
  it was found by.

- **`persistStore(host, { file, intervalMs })` / `restoreStore(file,
  definition)`** — a dedicated host's store document, snapshotted to a RedEX
  file and restored on start. A snapshot is written only when the document
  changed, and again on `close()`. Restore returns the newest snapshot that
  matches the definition's id and version and passes its validator.
  Structural: this package still does not depend on `@net-mesh/browser`.

- **`MeshNode.onStreamData(streamId, handler)`** — every event on a
  stream, with `peerNodeId`: the peer whose session authenticated it.
  `recv` / `recvShard` return events with no sender; this is the receive
  path for anything that decides by who is asking. One subscription per
  stream id; `close()` hands the stream back to `recv`.
- **`streamIdFromLabel(label)`** — the stream id a label names, the same
  derivation the browser package uses (now one function, in the wire
  crate).
- **`StreamConfig.lossy`** — a fire-and-forget stream whose packets ride a
  browser session's unordered, zero-retransmit DataChannel (refused with
  `reliability: 'reliable'`); `meshStoreTransport` passes `lossy` through,
  so a Node dedicated host can run `@net-mesh/browser/netcode`.
- **`meshStoreTransport(mesh, { listen })`** — the browser package's
  `StoreTransport` over a native node: a dedicated host for
  `@net-mesh/browser` stores, with `authorize` seeing each player's real
  id.

## Unreleased — targets 0.35.0

### Breaking

- **`CapabilityFilter.minVramMb` and `.minMemoryMb` are now `minVramGb` and
  `minMemoryGb`, in gigabytes.**

  Rename **and** rescale: `{ minVramMb: 16_384 }` becomes `{ minVramGb: 16 }`,
  not `{ minVramGb: 16_384 }`.

  The old names never reached the substrate. The native binding generates
  `minVramGb` / `minMemoryGb`, napi passes through the fields it knows and
  ignores the rest, and neither side treats an unknown key as an error — so
  both filters were dropped in transit and every threshold matched
  everything. A query written as "at least 16 GB of VRAM" returned nodes with
  none.

  That makes the upgrade a behaviour change in one direction only: queries
  using these axes were already returning **more** nodes than asked for, and
  will now return the correct, smaller set. Nothing that used to match will
  stop matching for any reason other than the filter finally applying.

  TypeScript callers get a compile error and can rename against it. **Plain
  JavaScript callers get neither an error nor a warning** — the old key is
  silently ignored exactly as it was before, so the filter stays inert
  instead of becoming correct. Grep for `minVramMb` and `minMemoryMb` before
  upgrading.

- **The `@net-mesh/core` peer range is now `>=0.35.0`.**

  `findBestNode` and `findBestNodeScoped` dispatch straight into the native
  binding, and 0.34.0 has neither symbol. Against that core they resolve
  cleanly at install and fail at the call site with
  `this.native.findBestNode is not a function`.

### Added

- **`MeshNode.recv(limit)`, `.recvShard(shardId, limit)`, `.numShards()` and
  `.shardForStream(streamId)`** — the receive half of the mesh, previously
  reachable only by dropping to `@net-mesh/core`.

  The SDK wrapped `registerChannel`, `subscribeChannel` and `publish` but
  forwarded none of the native binding's poll verbs, so a subscriber could
  join a publisher's roster and had no supported way to read a delivered
  payload. Rust (`recv_shard`) and Python (`poll_shard`) already had one.

  ```typescript
  await subscriber.subscribeChannel(publisherId, 'config/edge');
  for (const event of await subscriber.recv(64)) {
    apply(event.rawBytes);
  }
  ```

  `recv` sweeps every shard starting from a rotating one, so a busy shard
  cannot starve a quiet one and events are not returned in shard order. Pair
  `recvShard` with `shardForStream` when you want one stream instead of the
  merge. Payload bytes are on `rawBytes`; `raw` is the UTF-8 view and is empty
  for binary payloads.

- **`MeshNode.findBestNode(requirement)` and `.findBestNodeScoped(requirement,
  scope)`** — single-winner capability discovery, previously Rust, Go and C
  only.

  Where `findNodes` returns every match and leaves the choice to you, these
  apply the requirement's weights and return one node:

  ```typescript
  const target = node.findBestNode({
    filter: { requireTags: ['gpu'] },
    preferMoreVram: 1,
  });
  if (target !== null) { /* … */ }
  ```

  `preferMoreMemory`, `preferMoreVram`, `preferFasterInference` and
  `preferLoadedModels` are each optional; an omitted weight means that axis is
  not consulted. Weights must be finite — `NaN` and `Infinity` throw, because
  neither has a meaningful clamp and a `NaN` weight would quietly select as
  though the axis were unweighted. Finite values outside `[0, 1]` are clamped
  by the substrate, so every binding shares one clamp.

  Ties, including the all-weights-omitted case, resolve to the lowest matching
  node id.

  **`null` means no match, and `0n` is a real node id.** Test `=== null`,
  never falsiness.

  Both are local and synchronous: they read this node's capability fold and
  send nothing, so they only see peers whose announcements have already
  arrived.
