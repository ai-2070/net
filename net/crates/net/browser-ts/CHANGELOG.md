# Changelog

Notable changes to `@net-mesh/browser`.

This file records what a page has to do differently. The full
per-release story for the whole system lives in the crate's release
notes (`net/crates/net/docs/releases/`); this is the subset that
reaches this package's public surface.

`@net-mesh/browser` and `net-mesh-leaf` (the wasm) are released
together and must be upgraded together: the package declares the
wasm-bindgen boundary in `src/wasm.ts`, so a version skew shows up as a
missing method at the call site rather than at install time. Unlike
`@net-mesh/sdk`, this package never depends on `@net-mesh/core` — see
the README on why it is a sibling package rather than a sub-path.

## Unreleased

- **A lossy stream no longer stalls while packets are lost.** Lost bytes
  held their part of the 64 KiB send window for 2 to 4 seconds. The peer's
  next grant now gives it back, unless the link is overloaded. No API change.
- **`disconnected` is raised when the anchor is lost.** The leaf notices
  the closed or failed connection, ends the session and fails the calls
  on it. The event has a new optional `peerNode`: compare it with the
  `connected` event's to tell the anchor from another peer.
- **A replica's delta that touches only entities of collections declared
  in `entities` is validated by those parsers alone**, as `setEntities`
  is on the host.

## Unreleased — capability announcements as signed parts (slice 7)

- **The `announcement` event decodes.** The leaf emits it nested,
  `{"type":"announcement","announcement":{…}}`, and the decoder read
  `nodeId`, `capabilities` and `rtcAddr` from the top level, where none
  of them are: every field came back empty. It now reads the nested
  object, and carries `entityId`, `noisePubkey`, `version`, `complete`,
  `tools` and `metadata` too. `verified` is always `true` (the leaf
  emits no event for an announcement it cannot verify).
- **Two new events**, for nodes that announce as signed capability
  parts: `capability_entry` (one entry of a node landed, changed or
  left: `nodeId`, `kind`, `id`, `change`) and `capability_complete`
  (`nodeId`, `complete`, `era`, `revision`).
- **`query` descriptors gain `complete`, `tools` and `metadata`.**
  `complete` is `false` while a node that announces as parts still has
  parts missing, or has entries this leaf skipped over its local budgets
  (an entry over its size limit, past its per-node caps): a positive match is real, a negative one is not yet
  proof of absence. `tools` lists such a node's tool ids. A large
  anchor (hundreds of tools) is now discoverable from a browser.
- **`announce` sends parts.** The announcement goes out as signed
  capability parts, plus the whole-set copy while it fits one packet; a
  later `announce` to the same peer sends only what changed; the first
  to each peer — another anchor, or the same one over a new session
  after a reconnect — sends it the whole announcement. A set over one
  packet is no longer refused with `AnnouncementTooLarge`.

## Unreleased — store fixes from the 2026-11-14 audit (Mediums H1, H2)

- **One dead replica no longer silences the others.** A host sends each
  replica's frames on a chain of its own. Before, the first replica whose
  sends failed for good aborted every commit's batch, and the replicas
  behind it missed every update until its lease ran out. A failed frame,
  and that replica's frames after it in the same batch, are counted
  `send-failed` (once per frame, where it used to be once per batch).
- **An action refused for capacity is not sent.** With
  `MAX_OUTSTANDING` requests already waiting, `act` (and `setInterest`)
  rejected with `capacity` but still transmitted the frame, so the host
  could execute an action its caller was told had been refused. The
  refusal now comes before anything is sent, and takes no sequence. A
  `setInterest` refused for capacity no longer changes the replica's
  interest set either: it used to be kept, and the next join or resume
  carried the refused set to the host.
- **A host closes a peer's reply stream with the peer's last handle.**
  Once a peer has left, expired or been refused, and the frame that says
  so has been sent, its stream is closed. Before, every reply stream
  stayed open until the host closed, one for each peer it had ever
  answered. A peer that comes back is served on a new stream. Only that
  store's stream goes: a sibling store of the same definition on the same
  node, which the peer is still in, keeps serving it on its own stream,
  although both ride one label.
- **A closed host refuses writes.** From `close()` on, `setState`,
  `setEntities` and `setEntity` throw `StoreError` `closed`, and the
  host's own subscribers are no longer called. `getState()` still returns
  the last state. Before, the setters kept changing a document no replica
  would hear about. Code that writes during teardown (a world region's
  `storeRegion` commit, a lease-renewal timer) has to stop before it
  closes the host, or handle the error.
- **A replica whose sends fail stops reporting a current view.** When the
  transport cannot carry a replica's frame (an input, a keep-alive, an
  action), a `ready` replica keeps its last state but reports
  `{ phase: 'reconnecting', stale: true }` with the transport error, drops
  inputs as `not-ready` and holds `ready()` until a fresh view is
  installed. Ten seconds after the failure the replica asks for one
  itself (a resync on the handle it holds), so a host that is still
  there brings the view back without the page doing anything;
  `reconnect()` asks at once. An unanswered ask is re-asked like an
  unanswered join, and a host that never answers ends the replica
  `failed` with a `timeout` error. The frame that failed is never re-sent.
  `setAudience` on such a replica sends a fresh request even for the
  audience it already has (it used to wait for a request nobody had sent,
  and fail at its deadline), and a `setInterest` waits for the healed view.
  A send that fails on the session `reconnect()` replaced (one still in
  flight when it was called) is ignored: it used to mark the new view,
  which the resume had already installed, stale. A refusal of one frame
  does not count as a failed send here: an action or input too large for
  one message is refused before it is sent (`act` rejects `capacity`,
  `input` returns `{ type: 'dropped', reason: 'capacity' }`, and neither
  takes a sequence), and a frame the transport refuses on its own account
  (too large, backpressure, a full retransmit window) fails only that
  call.
  Before, a host that vanished without a goodbye left the replica
  `ready` and not stale for good.
- **A failed `hostStore` no longer keeps its name.** When construction
  threw (say, an initial state the validator refuses), the store's name
  stayed taken on that transport, and a corrected retry was refused as
  `already hosted`. The name is now taken only once construction succeeds.
- **A join still waiting for its handle ignores another store's
  goodbye.** Every store on a host reaches a page's joiners on one stream.
  A `joinStore` that had not yet learned its handle took a sibling
  store's closing notice as its own and closed, although its own store
  was live. Before its handle is known, a joiner now accepts only messages
  that answer its own join.
- **A replica's inputs coalesce per name, as documented.** `input()` keeps
  at most one frame in flight and one value waiting for each input name;
  a newer value replaces the waiting one, which is never sent. A burst of
  a hundred calls in one frame now costs two sends, not a hundred.
  `replaced` now means an unsent value was dropped: before, every call
  after a name's first returned `replaced`. Values still waiting are
  dropped by `reconnect()` and `close()`.
- **`reconnect()` starts its own retry clock.** A replica that had been
  ready for more than ten seconds treated its resume as overdue on the
  first tick, sent a fresh join, and lost its handle (and the action
  ledger behind it). An unanswered resume is now re-asked ten seconds
  after `reconnect()`, like any other transition.
- **An `async` input or action handler is refused, whatever wraps it.**
  Handlers are synchronous, and one that returns a promise is rejected
  with nothing committed. An input handler's return was discarded, and an
  action's output parser could turn the promise into a valid output, so
  the writes an `async` handler made before its first `await` were
  committed. Both are now refused as `action-rejected` (an input is
  dropped, as any rejected input is), from a replica and from `hostPlayer`.
- **A refused `joinStore` leaves nothing running.** When the join could
  not be encoded (an audience of more than 32 labels, say), `joinStore`
  threw `invalid-data` but had already registered its transport listener
  and three timers, which nothing could release. The join is now encoded
  first.
- **An entity with the id `__proto__` reaches every view.** Declared
  `visibility` rules and interest filtering rebuilt entity maps by
  assignment, which called the prototype setter instead of keeping the
  entry, so the entity was missing from what a replica received. Your own
  `state` validator has to keep such an id too (define it rather than
  assign it) if it rebuilds maps.
## Unreleased — netcode, world and lobby fixes (audit Mediums, H3/H4)

- **A `float32()` value past the float32 range goes as JSON.** A finite
  number such as `1e39` was written as an infinity, and the player refused
  the whole snapshot. The writer now refuses it, so that player gets JSON
  for that tick (`dropped['codec-write-failed']`), as for any value a
  codec cannot carry.
- **`joinShards`' `ready()` waits on a shard added while it waits.** An
  assignment that added a shard without replacing one let a pending
  `ready()` resolve once the old shards had delivered, though the new one
  had sent nothing.
- **A removed entity is no longer predicted.** A complete snapshot without
  the player's own entity (despawned, or filtered out by `visible` or
  interest) ends its local prediction, so `view()` stops drawing it and
  `input()` no longer moves it; a later snapshot that carries it predicts
  it again. A snapshot that lost the entity's chunk, or its binary name,
  is not read as a removal.
- **Interest survives the host forgetting it.** A player whose host timed
  it out (or was re-created) went on receiving everything, because it had
  already seen its interest acknowledged and never sent it again. The
  player now follows the newest snapshot's echo down as well as up, and
  sends its set again. A page reloaded under the same identity numbers its
  set above the version the host kept for the page before it, which the
  host would otherwise ignore as stale.
- **A late player draws a path NPC** (the sharded-arena shard host
  recipe). After a path NPC's announce window the recipe stopped sending
  it to players, so a player that joined later had no snapshot entry for
  `npcModes` to build the path pose on, and never drew it. The recipe now
  sends a path NPC to players on one tick every `paths.refreshMs` (default
  1000) after the announce window, so any player without an entry gets one
  at the next refresh: one that joined late, a page reloaded under the same
  identity, one whose interest took the NPC in later, or one whose stream
  opened late or lost the window's snapshots. (A per-player window from
  its first snapshot, as first done here, missed all but the first.) No
  frame a player sends confirms which entities reached it, so the host
  re-sends rather than tracks; the refresh also keeps hp and the rest
  fresh. A game that copied the recipe should copy this too, and resolve
  `npcModes` every frame, since a refresh entry is in the view for about
  one tick.
- **Every `lobby.close()` waits for the teardown.** A second call while
  the first was still closing resolved at once, before the store was
  closed and the lobby withdrawn. Every call now returns the same promise.
- **Ghosts last for their sender's cadence.** A region expired a
  neighbour's ghosts after five of its OWN ghosting rounds, so a neighbour
  that ghosted less often vanished for part of every round. Ghost frames
  now state the sender's cadence (`e`), and the receiver holds them for
  five of the sender's rounds (a stated cadence is capped at 10 s). A
  frame from an older sender, which states none, is judged as before. The
  stated cadence is the one frames really go out at: `everyMs` rounded up
  to whole `tickMs`, since ghosts are sent only on the tick, so an
  `everyMs` under the tick (`0` is every tick) no longer has its ghosts
  dropped between frames or its frames refused as malformed. A receiver
  counts a stated cadence as at least one of its own ticks.
- **A world region follows its host's restart.** A ready region whose
  replica turned terminal (its host's store closed, or restarted at the
  same node) stayed `ready` with an empty view, and `act` went to the dead
  replica until the player moved away and back. It now goes to `failed`,
  and is looked up and joined again every `retryMs`. An action in flight
  on the old replica is settled by its close, not re-sent.
- **Two regions on one node can hand off to each other.** The directory
  leaves the node itself out, so a handoff between colocated regions froze
  the entity and was dropped as `unknown-region` until it was given up. A
  `regionHandoffs` driver now registers its region with its link
  (`HandoffLink.serve`, optional for a custom link), and a message to a
  region served on the same transport object and label is delivered
  in-process, through the same validation and step driver. Ghosts and
  forwarded actions between such regions take the same path.

## Unreleased — world and netcode fixes from the 2026-11-14 audit

- **`joinWorld` announces the player.** A browser host refuses a relayed
  handshake from a peer it holds no announcement for, so a fresh player
  could find every region host and join none. The view now announces
  `worldPlayerTag(world)` while open, waits for the first announcement
  before connecting, and withdraws it on `close()`. `announce` replaces a
  node's tags: pass the others in `tags`, or `announce: false` if the page
  manages its own announcement.
- **Two regions on one node no longer both act on one message.** Link
  frames name their destination region (`t`), and a driver ignores frames
  for another region. A frame from an older host, which names none, is
  handled as before on a node with one region, and dropped as
  `no-destination` on a node with several, where every region would act on
  it.
- **`reoffer` is bounded.** An unresolved handoff can be re-offered only
  while the destination still remembers its decision (counted from the
  first offer). Past that, `reoffer` rejects and the entity stays frozen
  for an operator: a re-offer then could make it live twice. One further
  `giveUpMs` is reserved for delivery, and a handoff stored by an older
  version (no recorded start) is not re-offered at all.
- **No answer goes back before it is durable.** After a failed `persist`,
  every later step persists again before sending, so a duplicate offer or
  action is no longer answered from memory alone.
- **Forwarded actions carry the sender's retry horizon** (`g`), and the
  receiver keeps that action's record at least that long. `actionTiming` is
  validated like `timing` (`RangeError` unless retention exceeds give-up). A
  `giveUpMs` above `MAX_ACTION_HORIZON_MS` (now exported), the longest horizon
  a receiver honours, is refused too.
- **Netcode.** A stream opener that throws synchronously no longer wedges
  the player. A client reloaded under the same identity renumbers its
  inputs above the host's retained boundary
  (`stats().inputFloorRaises`), and holds its first inputs until the
  host's first snapshot. JSON snapshots carry the host instance (`h`), so
  a re-created JSON host is not frozen out by its reset tick counter.
- **Two identities on one origin keep their own leaders** (`net-mesh-leaf`).
  Each leader lock now has its own generation record, so opening a second
  identity's session on the same database no longer makes the first
  identity's leader stand down at its next revalidation. Nothing changes
  for a page; the IndexedDB `leader` store gains one record per lock scope.
- **`close()` fails every pending call** (`net-mesh-leaf`), including calls
  to a peer reached directly: an ordinary call with an `RpcError` of kind
  `session-lost`, an organization-scoped call or serve with
  `OrgSessionLostError` (`org-session-lost`). Before, only the anchor's
  calls failed, and a call to a direct peer never settled.

## 0.45.1 — a closed stream keeps hearing its peer

- **Closing a stream no longer silences its peer.** After `close()`, frames
  the peer still sends on that label reach `node.onEvent` as `stream_data`,
  exactly as for a stream the page never opened. Before, the node dropped
  them (counted `drops.stream_closed`) until the page reopened the stream,
  so closing a stream was worse than never opening it. `stream_closed` is
  no longer counted and reads 0.
- **A timed-out netcode player can rejoin.** `hostNetcode` closes a
  player's stream when it times the player out, and only learns about a
  player from its frames, so the change above was what locked a timed-out
  player out for good. It is now re-admitted when heard again and carries
  on from where it was applied.
- **A player cut off from its host stays quiet.** `joinNetcode` keeps at
  most the newest 64 unacknowledged inputs (older ones were never sent
  again anyway), keeps every input frame under one event (8,000 bytes) so
  it never rides as fragments, and while the host has said nothing for a
  second repeats its inputs only at the ping rate instead of with every
  input. A cut-off player used to upload about 700 kB/s.

## 0.44.0 — sharded matches, compact snapshots

- **`joinShards` merges a match split across several hosts** (topology A:
  every player joins every host). It runs one `joinNetcode` per shard host
  and draws each entity only from the shard that owns it in the installed
  `ShardAssignment` (`{ epoch, hosts, owner }`, or an `ownerOf` resolver).
  Inputs go only to the shard that owns you. A shard sending snapshots
  from another epoch is frozen at its last drawn state, minus anything it
  no longer owns, until it catches up or `setAssignment` installs its
  epoch. When ownership changes, the old owner's copy lingers for
  `lingerMs`. `stats()` reports each shard (with `silentMs`) and counts
  what the fencing dropped.
- **NPCs on paths.** An NPC on a known route can be published once, as an
  `NpcPath` record in the lobby store, instead of in every snapshot.
  - `pathAction({ assignment })` is the store action: only the NPC's
    owning host may write a record.
  - `npcModes().resolve(view, records, ownerNow)` is what a client draws
    from. It picks whichever source, snapshot or record, carries the
    higher mode version `mv`. While a due record is late it carries the
    NPC forward for up to 500 ms, and it blends every switch.
  - `pathAt` evaluates a path.

  Measured with 50 NPCs: 47 KB/s live, 1.6 KB/s on paths, per viewer.
- **NPCs in sharded matches.** A `ShardRecord` lists the NPCs its shard
  owns (`npcs`). `npcShard(id, shards)` places one deterministically
  (D7), and `withNpcs` spawns a batch. The validator refuses an NPC owned
  twice.
- **Recovering a lost host's players.** `NetcodeClient.latest()` returns
  the newest snapshot as the host sent it: the state a surviving host
  restores a lost host's entities from. `adoptPlayer(peer, { resume: true
  })` takes such a player's inputs from its next frame on, dropping what
  it had pending (`dropped['resumed']`).
- **Planned moves between hosts.**
  - `hostNetcode`'s `releasePlayer(peer)` returns `{ lastApplied }` and
    stops taking that player's inputs, unapplied and unacknowledged;
    `adoptPlayer(peer, { lastApplied })` resumes above it.
  - `joinNetcode({ sequencer })` with `createInputSequencer()` shares one
    input sequence across clients, which `joinShards` does for every shard.

  A moved player's inputs carry on, and an input the old host applied is
  never applied again.
- **A backlog of unacknowledged inputs is no longer cut to the newest 8.**
  When more than `inputRedundancy` inputs are waiting (a high-latency
  link, or a change of host), the next input frame carries all of them,
  up to 64. Before, the older ones were lost for good.
- **Sharded matches get an assignment record and leases**
  (`@net-mesh/browser/netcode`). `MatchAssignment` lives in the lobby's
  store and gives shard hosts, the squads each shard owns, and a lease
  per host:
  - `assignmentProblems` validates it: each player is owned exactly once,
    and no host owns its own squad.
  - `assignAction({ lobby })` is the store action only the lobby node may
    call.
  - `renewLeases` bumps the counters.
  - `leaseWatch` judges a counter on this node's own clock.
  - `shardAssignment` gives the `joinShards` view.
  - `authorizeTeams` admits `team:<name>` audiences.

  `hostNetcode({ live })` stops simulating and sending once its lease is
  lost. `joinShards({ live })` freezes the view (`stats().frozen`).
- **`NetcodeClient.sampleAt(hostTime)`** returns the host's entities as
  of a host time, from the snapshots the client holds, plus the gap
  between the two snapshots around that time. It returns `null` when no
  two snapshots bracket the time. This is history, never extrapolated: a
  shard host uses it to check a cross-host hit claim against where the
  shooter really was. `SnapshotBuffer.sample` is the same read.
- **An optional epoch on the netcode wire.** `hostNetcode({ epoch })`
  stamps `ep` on every snapshot and drops input frames stamped with
  another epoch (`dropped['stale-epoch']`). `joinNetcode({ epoch })` stamps
  inputs, and `stats()` gains `epoch` (from the newest snapshot) and
  `lastSnapshotAt`. Binary snapshots with an epoch use a new kind byte, so
  an older decoder refuses them rather than misreading them. Frames
  without `ep` are unchanged.

- **Compact netcode snapshots.** `hostNetcode` and `joinNetcode` take an
  optional `codec` built with `entityCodec({ x: quantized(0, 512), yaw:
  angle(), hp: uint(8), ... })`. When both ends have the same codec,
  snapshots are binary and about 7x smaller; otherwise they stay JSON, so a
  page without a codec keeps working unchanged. Two new frames ride the
  JSON wire: the codec fingerprint on join and ping (`f`), and a request
  for entity names (`u`). New stats: `binaryFrames`, `unnamedEntities`.
- **`joinNetcode` says why it has not joined.** `await net.ready()`
  resolves at the first snapshot and rejects with a typed `NetcodeError`
  after `joinTimeoutMs` (default 15 s): `no-announcement` (this node never
  heard the host announce, so it cannot reach it — the failure that used
  to wait silently forever), `unreachable`, `timeout`, or `closed`. The
  client keeps retrying regardless. `stats()` gains `connectOutcome` and
  `lastError`.
- **A pair left on the relay is no longer re-offered on every reopen.**
  When `joinNetcode`'s direct attempt ended relayed (`iceTimeout`, …),
  every stream reopen started a fresh ICE attempt, and one finishing late
  replaced the session under the stream. That was a loop that, under
  load, never delivered a snapshot. The stream now rides the relayed
  session, and direct is retried at most every `directRetryMs` (default
  30 s). Send failures now show in `stats().lastError`.
- **A lossy stream no longer wedges after loss.** On a fire-and-forget
  stream a lost packet's bytes were never credited back, so every loss
  shrank the 64 KiB send window for good; after a window's worth the
  stream refused every send (`backpressure … the peer has not granted
  more yet`), and a reopen kept the drained state. Credit stalled for
  2 s with bytes outstanding is now written off as lost (`net-mesh-wire`,
  `FIRE_AND_FORGET_RECLAIM_AFTER`); reliable streams are unchanged.
- **A peer pair can no longer end half-direct.** When a slow answerer's
  handshake reply crossed the offerer's deadline, the offerer fell back to
  the relay while the answerer reported `direct` and sent on a channel the
  offerer had closed: `peerAttempt` read `failed` on one end and `open`
  with `direct: true` on the other, for good. An answerer is now direct
  only once the establishment is proven, and an establishment its offerer
  abandons returns the pair to its relay (`net-mesh-leaf`).
- **Lobbies, joiners and region hosts refresh their announcements every
  30 s, not 2 s** (`LOBBY_ANNOUNCE_MS`, `REGION_ANNOUNCE_MS`). Every refresh
  floods through the anchor to every peer, so the load grows with the square
  of the players: at 64 players on one anchor a 2 s refresh pinned the
  host's anchor link at its SCTP advisory, starving every relayed pair. A
  change of players is still announced at once, and an announcement lives
  300 s. `joinLobby` gains `announceEveryMs`, as `createLobby` has. A node that
  connects later does not wait for a refresh: the anchor replays the
  announcements it holds to each session that enrolls, within its game.
- **Stream data is routed to its stream, not filtered by every stream.**
  Each `LeafStream`'s listener used to receive every node event and read
  it to find its own, so a host with one stream per player paid players ×
  events: at 64 players that was 13% of the host's main thread. Events are
  now routed by peer and stream id inside the wasm, on both the
  `connect()` and the `openSession()` paths (`net-mesh-leaf`). What a
  listener receives is unchanged.
- **A direct connection one side no longer recognises now recovers.** If
  a host held no session for a player that was still sending to it over
  an open direct channel, every packet was dropped and nothing noticed:
  the player's sends never fail and the connection stayed healthy. A
  1 × 96 run lost 3 players that way for its whole 240 s. The side
  without a session now tells its peer so on that channel and closes it
  (and logs `closed the direct link`). The other side treats that notice
  as a lost session, exactly as it already treated an ICE failure, and
  connects again. Before, only ICE could report a loss, which takes its
  30 s consent timeout after a peer leaves and never fires while the
  path is healthy. A channel the peer merely closes — its re-offer
  replacing the link, or its tab going away — is still not a loss: the
  session stays, and an open call still ends on its own deadline.
- **Fewer clock pings once the clock has settled:** `pingRate` (default
  4/s) until 8 samples, then `settledPingRate` (default 1/s). Every pong
  pays a packet's fixed transport overhead; measured in real browsers
  (1 host × 32 players) host upload fell from 2.19 to 1.82 Mbit/s.
- **Review fixes to this release's netcode** (sharded-match review):
  - A client drops acknowledged inputs with or without `local`, so it no
    longer sends 64-input frames for good after a backlog.
  - Binary snapshots carry the host's instance: a host re-created under the
    same label is no longer drawn under the old ids. The codec fingerprint
    gains a wire version, so peers from before this change use JSON.
  - `angle()` fields interpolate the short way (`lerpAngle`,
    `EntityCodec.interpolate`, the default with a codec).
  - `adoptPlayer`'s input boundary survives a slow first frame or an
    `authorize` refusal (`dropped['adopt-unauthorized']`).
  - A rejected `connectPeer` also waits `directRetryMs` before re-offering.
  - Name tables forget ids unseen for 10 s (`NAME_FORGET_MS`); a `u` request
    is honoured once per 100 ms per index, only for indexes that player was
    shown (`dropped['name-request-throttled']`).
  - Input seqs must be positive safe integers; `float32()` refuses NaN and
    infinities; `sampleAt` at a snapshot's exact time includes entities that
    first appear in it.
  - A failed announcement (lobby, seek tag, region host) is retried after
    1 s, doubling to 8 s (`ANNOUNCE_RETRY_MS`, `ANNOUNCE_RETRY_MAX_MS`).
  - `joinShards`: a rejoined shard keeps its last state until its first
    snapshot; `ready()` follows rejoins.
  - `leaseWatch` takes its first reading as a baseline, not a lease;
    `mayReassign` takes a `maxDeliveryMs` margin.
  - `assignmentProblems` validates shapes, own keys and `renewals`;
    `pathAction` matches NPC ids exactly. `npcModes` prunes its tracks,
    builds path poses on the freshest entry, stops drawing a live NPC no
    snapshot shows, and `stats()` reports `tracks`.
  - `regionHandoffs` gains `actionTiming` for forwarded actions.
  - The shard host recipe uses the netcode clock throughout (cross-host hits
    were refused `beyond-cap` with the old `Date.now` default), keeps path
    NPCs hittable and recoverable, and validates `setAssignment`.
  - `retryReport()` gains `channelClosed`: a far-end channel close is its
    own re-attempt trigger, and one channel's loss counts once.

## 0.43.0 — one identity per origin, bounded streams

- **`connect()` locks its identity.** With a custodial identity it takes
  a per-identity Web Lock, so a second tab running the same identity is
  refused with `IdentityError` until the first closes. `openSession()`
  elects under the same lock. A page that runs several nodes with one
  identity on purpose passes `lockIdentity: false`.
- **An unread `LeafStream` is bounded.** Before a consumer attaches it
  holds at most 1,024 frames or 1 MiB, dropping the oldest;
  `droppedBeforeConsumer` counts them. It used to buffer every frame,
  and the store, netcode and region links never read theirs.
- **Store handles are capped at 16 per peer.**
- **A follower tab's org calls have a deadline,** across the open and
  every stream leg; a proxied call carries the absolute deadline.
- **A leader change no longer strands a store:** session streams retire
  with the reopenable "stale stream handle" error, and
  `joinStore().reconnect()` closes the stream it replaces.
- **`lobby.kick` reads node ids in decimal,** and the join key reaches
  `authorize` on every read decision.
- **The STUN probe's `notRun`** now also covers gathering that completes
  beside a public host candidate with nothing reflexive and no "no
  response" report (an engine may suppress that reflexive candidate).
  Anywhere else it is silence, and blocked UDP is still `udp-blocked`.

## 0.41.1 — two pages can connect to each other at once

- **`connectPeer` from both sides no longer cancels both attempts.** When
  two pages called `connectPeer` on each other at the same moment, each
  answer retired the answerer's own offer, both ran out their ICE
  deadline, and the pair stayed relayed. Every game had to hand-code a
  tie-break. The SDK now does it, on `BrowserNode` and `MeshSession`
  alike:
  - the page with the **lower** node id offers;
  - the higher one answers an offer from that peer that arrived within
    the offerer's ICE deadline instead of offering back, and answers one
    that crosses its own offer while that is under way. Once an answer
    has started, its outcome is the call's;
  - `acceptPeer` while this surface's own `connectPeer` for the peer is
    in flight takes that call's outcome.

  Offers are learned from the surface's verified signal events. With
  none, or with the peer's node id unknown, `connectPeer` behaves as
  before. One offerer per pair is an attempt at a direct link, not a
  guarantee of one: read `peerAttempt()`.
- **`joinLobby`'s `close()` resolves only once its withdrawal has
  settled.** An announcement replaces a node's whole tag set, so a
  withdrawal still in flight when the page went on to `createLobby`
  could land after the new listing and erase it. The withdrawal also
  waits for any seeking announcement still in flight.
- **`counters()` reports each drop reason.** The leaf's nested `drops`
  object came back as the string `"[object Object]"`; nested groups now
  flatten to dotted keys (`drops.<reason>`), each still an exact decimal
  string.

## 0.41.0 — the whole module surface is exported

- **Every module-level export is reachable from an entry point.** Code
  that builds its own transport or tooling on the primitives the
  high-level verbs use no longer copies them out of the package:
  - `@net-mesh/browser/netcode`: the wire helpers `eventPeer`,
    `peerHex`, `encodeFrame`, `decodeFrame`, `chunkOf`,
    `snapshotFrames` and the limits;
  - `@net-mesh/browser/store`: the store internals (wire codec,
    ledger, chunker, assembly, patch, owner and replica);
  - the root: the peer driver, the org trampolines and refusal
    constants, `StreamIdentityError` and the `LeafWasmOrg*` types;
  - `leader`: `PromotionFailedEvent`.

  Additive: nothing that was exported before changed.
- **A host whose hex node id has no letters is joinable.** `joinStore`
  read its `host` the way it reads an event's peer, where a string of
  digits is decimal, so for about one host id in 1,800 the joiner
  addressed a different node and could never join. An id the caller
  holds (a lobby's host, a descriptor's `peerIdHex`, `nodeIdHex()`) is
  now read as hex. The same fix covers the host store's own authority,
  the region directory's hosts and the handoff link. 0.39 fixed the
  joiner's own id; this is the host's.

## 0.39.0 — connectPeer waits for an attempt under way

- **`connectPeer` no longer cancels an attempt that is still under
  way.** Every offer replaces the pair's link, so a second
  `connectPeer` while the first was connecting cancelled it, and both
  callers ended on the relay or in `iceTimeout`. That happened without
  any page doing anything unusual: `joinLobby` reaches the host, then
  the store it joins reaches it again before its first stream, and
  netcode beside a store does the same. Now, per node (`BrowserNode`
  and `MeshSession` alike):
  - a call while another `connectPeer` for the same peer is in flight
    resolves with that attempt's outcome, without offering again;
  - a call while an `acceptPeer` for the peer is in flight waits for it,
    and takes its outcome when that settles the pair: `direct`;
    `iceTimeout` or `udpBlocked` (an offer straight after would almost
    surely end the same way, a whole ICE deadline later, and the routed
    session stays in place); or `superseded` naming a newer attempt
    (an offer would cancel it). Only after an inconclusive answer
    (`handshakeFailed`, `noAnnouncement`, a supersession with no
    successor) does it offer;
  - concurrent `acceptPeer` calls share one answer;
  - the healthy-pair reading is taken inside that gate, just before any
    offer. On a `MeshSession` it is a proxy round trip, and read ahead of
    the gate it could go stale while an answer finished.

  This completes the healthy-pair rule from 0.37.0 (a pair already
  direct is never re-offered): a page or library may call `connectPeer`
  "to be sure" at any point, without knocking out the link it is asking
  about. Settled attempts are not remembered, so a later call after a
  failure is a fresh attempt. Another tab's node is outside the rule, as
  it is outside the surface.

- **`createLocalMesh` reports a frame's peer as exact decimal**, as the
  real node's `stream_data` does; it used to hand out the sender's hex
  id. A hex id with no letters in it (about one random id in 1,800)
  then read as a different node's decimal, and a store hosted on the
  local mesh answered that joiner at an id that was not on the mesh. A
  test that compared `peerNode` with `nodeIdHex()` compares it with the
  decimal now.

## 0.38.2 — dual-stack anchors

An anchor can now serve IPv4 and IPv6 players at once
(`net-mesh anchor serve --rtc-bind 0.0.0.0:7101 --rtc-bind '[::]:7101'`).
What a page sees:

- **The anchor needs a STUN endpoint in each family too**
  (`--rtc-stun-bind` of each family). Without a media permission a
  browser's only candidate on a network is the server-reflexive one from
  a STUN server of that family. The default ICE servers now use every
  STUN endpoint the anchor publishes (`stun_addrs`).
- **Firefox on a pure IPv6-only network (no IPv4 route) is unsupported.**
  It gathers nothing there, and the connect fails `ice-timeout`, not
  `udp-blocked`. On 464XLAT networks, as mobile IPv6-only networks are,
  it connects. Chromium works on both.
- **A probe the engine failed before it gathered reads `notRun`**, not
  `unanswered`, so it can never produce `udp-blocked`.
- **Public anchors.** An anchor started with `--open-games` issues a
  credential for any game id from any page, keyed on the page's origin
  and the id, so no operator setup is needed. `requestCredential({
  anchorUrl, game })` is unchanged. Two sites naming their game alike
  get two separate games and never see each other's lobbies.
- **Connecting needs no change.** The anchor's answer offers a host
  candidate per family, and the browser pairs with whichever its network
  reaches.
- **`udp-blocked` is stricter and says less.** The leaf now probes
  **every** endpoint the anchor published, under one deadline, and
  reports `udp-blocked` only when the anchor answered over HTTPS and
  **every** probe went unanswered. One answered family, an unrun probe,
  or no endpoints at all stays `ice-timeout`. So an IPv6-only player
  whose IPv4 probe is silent is no longer told UDP is blocked.
- **The `udp-blocked` message states the observation, not a cause.** It
  now reads `no UDP response from the anchor's advertised endpoints: its
  HTTPS bootstrap succeeded but STUN bindings to … went unanswered`,
  because blocked UDP, a stopped UDP listener, a wrong advertised address
  and loss all look the same. The `kind` is unchanged. Match on `kind`,
  never on the message.
- **`UdpBlockedEvidence.probedAll`** lists every endpoint probed; `probed`
  is still the first.
- **`ConnectedEvent.rtcAddrs`** lists every endpoint the anchor published,
  primary first. `rtcAddr` is still the primary.
- **The Rust and TypeScript probes agree** on what "answered" means: a
  server-reflexive candidate, or a STUN error response (code below 700).
  The wasm probe used to ignore error responses.
- **New exports:** `classifyRtcFailureAll`, `probeStunBindings`,
  `probeEventAnswers`, `stunProbeAnswered`, `candidateLineIsReflexive`,
  and the `EndpointProbe` and `ProbeEvent` types.

## 0.37.0 — the first npm release

Everything in this file ships in 0.37.0, the package's first release on npm.
This section is what landed last; the section after it is the initial surface.

### Added

- **`@net-mesh/browser/world`: at-most-once entity handoff between region
  hosts** (plan §9). Pure steps over a region's persisted state: `beginHandoff`
  freezes an entity and offers it; `onHandoffOffer` decides each handoff id
  once and answers every repeat the same way; `onHandoffReply` settles, and
  only an explicit refusal brings the entity back; `retryHandoffs` re-offers
  and, after `giveUpMs`, reports `unresolved` while keeping it frozen;
  `reofferHandoff` resumes it; `locate` answers where an entity is.
  **Contract:** make each step's state durable before sending its messages.
  A deterministic simulation (300 seeds, with loss, duplication, reordering
  and host crashes) finds no entity ever live twice and no id admitted twice.
  - **Over the mesh:** `handoffLink({ transport, label, peerOf })` carries the
    messages. It accepts a message naming region X only from the node that
    hosts X, so a player cannot forge an offer or a reply.
    `regionHandoffs({ link, region, load, commit, persist, … })` runs the
    steps in order: commit, `persist` (awaited), then send.
    `storeRegion(host, { collection, ledger })` keeps a region's entities and
    its handoff ledger in one store document, so `persistStore` saves both
    together; `parseHandoffLedger` validates the ledger. Tested between two
    hosts on the local mesh and between two native `MeshNode` hosts
    persisting to RedEX.
  - **Cross-border actions:** `regionHandoffs({ actions })` serves named
    actions, and `handoffs.forward(to, name, input)` asks a neighbour. The
    neighbour runs each action id once, records the outcome durably with its
    effect, and answers every repeat the same way. A forward rejects with
    `BorderActionError` `refused` (the neighbour said no) or `unresolved`
    (no answer: it may have run, never twice). A simulation over 300 seeds
    with loss, duplication and crashes finds no action applied twice.
  - **No pop at borders:** `joinWorld`'s `lingerMs` (default 500) keeps an
    entity that vanished from a held region at its last state until it
    appears elsewhere. A handoff freezes it at the source before the
    destination shows it. `handoffLink`'s `refresh` (e.g.
    `directory.lookup`) re-reads the directory when a destination is unknown
    or a sender does not match it.
  - **Ghosting:** `regionHandoffs({ ghosting })` mirrors a region's
    entities near a border to the neighbour across it, read-only. Read them
    with `handoffs.ghosts()` / `onGhosts`. A newer frame replaces an older
    one, an empty frame clears, and a silent neighbour's ghosts expire.
    `ghostTargets` names which neighbours an entity at a position reaches.
  - **Regions and a player's view:** `regionOf` / `regionsAround`;
    `announceRegions(node, world, regions)`, which re-announces every 2 s;
    `regionDirectory({ node, world, trustedHosts })`, where a region more
    than one untrusted node claims is `ambiguous` and never guessed; and
    `joinWorld(...)`, which keeps replicas of the 3×3 regions around the
    player (released beyond 5×5), merges them into one `bindEntities`-ready
    view, and sends `act` to the player's region.

- **Netcode: interest keys.** `hostNetcode({ interest: (id, entity) => key })`
  and `joinNetcode({ interest: keys })` / `setInterest(keys)`: a player
  receives only the entities under the keys it named. An entity keyed `null`
  is always delivered. `visible` stays the permission, and interest only
  narrows it. The key set crosses the lossy carrier as a versioned frame,
  repeated until a snapshot echoes the version back.
- **Netcode: large snapshots travel as chunks.** A snapshot over the host's
  `maxFrameBytes` (default 8000) is split into chunks that each fit one
  event, with each entity always in the same chunk. A lost chunk no longer
  loses the whole snapshot: its entities are carried over from the previous
  snapshot for that tick, and the player's own entity is never reconciled
  against a carried-over copy. `stats().partialSnapshots` counts these. Host
  and players must run the same release: an older player would treat each
  chunk as a whole snapshot.
- **Netcode: correction smoothing and extrapolation.** `joinNetcode`'s
  `correctionSmoothingMs` (default 100, `0` snaps) blends a reconciliation
  correction in instead of jumping; inputs keep applying during the blend.
  `extrapolateMs` (default 0) carries remote entities on along their last
  motion when the newest snapshot is late, capped at that long.

- **Entity writes: `setEntities(collection, changes)` / `setEntity(collection,
  id, value)`** on the host handle, for collections that declare a per-entity
  parser in the definition's new `entities` field. Only the written entities
  are validated, and the whole-document `state` validator does not run. At
  8,000 entities a commit drops from about 16 ms to about 2 ms. `undefined`
  removes an entity. `scripts/bench-world.mjs --write entities` measures it.
- **Per-player views cost what changed, not the world.** When an entity write
  touches only collections declared in both `interest` and `entities`, and
  the host projects by declared `visibility` rules alone, each player's delta
  projects just the changed entities. 8,000 entities under an `owner` rule
  with 16 players: 459 → 25 ms a commit. `host.counts().sparseViews` counts
  it.

- **Netcode: `@net-mesh/browser/netcode`** — `hostNetcode` (fixed-rate tick
  loop; inputs applied exactly once per player however often the lossy
  carrier repeats them; per-player `visible` filter; `authorize`; capped
  lag compensation `rewind(seen)`, default 200 ms) and `joinNetcode` (clock
  sync, snapshot interpolation a delay behind the host, local prediction
  with reconciliation, redundant inputs). Transport-agnostic: a browser
  node, the local mesh, or a Node dedicated host via `meshStoreTransport`.
  Also `ClockEstimator`, `SnapshotBuffer`, `lerpNumbers`.
- The store's transport type accepts `lossy?: boolean` on `openStream`.
- **Lossy streams: `openStream({ reliability: 'fireAndForget', lossy: true })`**
  — for high-rate state where only the newest value matters. Every stream
  used to share one ordered, fully retransmitted DataChannel, so one lost
  packet delayed everything behind it. A lossy stream's packets ride a
  second, unordered, zero-retransmit channel (`net-u`): prompt or not at
  all, never delaying anything, and dropped rather than queued behind a
  backed-up buffer. The receiver's fire-and-forget semantics are unchanged
  (gaps skipped, the newest value wins). `connect()` nodes only for now;
  an anchor or peer that opens no lossy channel still gets the packets on
  the reliable one. **Upgrade the anchor with the package**: an older
  anchor treats the second channel as its only one.

- **`rememberedIdentity(key?)`** — the same player on every visit for
  `connect()`: the node's two secrets, created once and kept in
  `localStorage` (`connect({ …, ...rememberedIdentity() })`). Without it,
  `connect()` is a new node on every page load.
- **Fixed: a lobby could not be joined over a real anchor.** A browser node
  accepts a relayed handshake only from a peer whose signed announcement it
  holds, and a joiner announced nothing — so the host refused it and the
  store failed with `no session with 0x…` (the local mesh does not model
  this; a real anchor run found it). `joinLobby` now announces
  `net-lobby:<game>:seek:<host>` while playing (new `tags` option keeps the
  page's own), and retries reaching the host until `timeoutMs`, failing as
  `LobbyError('not-found', "could not reach the lobby's host …")`.
- **`requestCredential({ anchorUrl, game })`** — an anonymous visitor
  credential from an anchor started with `net-mesh anchor serve --game`,
  returning `{ credentialB64, bootstrapUrl, game }` for `openSession()`.
  Failures are a typed `CredentialRequestError` (`unknown-game`,
  `rate-limited`, `malformed-request`, `unreachable`, `unexpected`).

- **Fixed: a change inside a map resent the whole map.** The owner's
  diff goes one level deeper for maps, so moving 25 of 500 ships sends
  those 25, not all 500 (62 KB → 3 KB per player per tick, measured).
- **Faster declared visibility** (linear instead of quadratic) and no
  re-validation of an identity projection. `npm run bench:world`
  measures host time and bytes per player across world sizes.
- **Fixed: a validator that cancels during assembly** published the
  cancelled document before clearing it; the installation is now
  abandoned before anything is published.
- **Interest management.** `defineStore({ interest: { <entity map>:
  (entity, id) => key | null } })`; `joinStore({ interest })`,
  `setInterest(keys)` (also on `hostPlayer` and `joinLobby`). Only
  entities whose key is in the set are delivered, as per-entity ops;
  far changes send nothing; interest changes are one additive delta
  (new `int` wire message; optional `int` on `join` / `resume`). Grid
  helpers `cellKey`, `cellsAround`, `stickyCells`, `sameCells`.
- **Fixed: a replica sent nothing on a commit then saw a gap.** A delta's
  `base` was the owner's previous revision, so a replica whose view had
  not changed (and was sent nothing) detected a gap on its next delta
  and re-fetched its whole view. `base` is now the revision that
  replica is at.
- **Declared visibility.** `defineStore({ visibility })`: path → rule
  (`'everyone'`, `'nobody'`, `'owner'`, or audiences; `x.length` reveals a
  hidden array's count), presets `'open'` and `'card-game'` with
  overrides. Enforced by the host after any `project` / `projectFor`
  (which become optional). Hidden entries are removed, hidden fields
  become `HIDDEN` (`hiddenOr`, `isHidden`); a validator that refuses the
  marker is refused at `hostStore`. `assertHidden` and `projectVisible`
  for tests; `hostStore({ dev })` warns about an undeclared
  everything-to-everyone store and about projections the validator
  refuses.
- **`onEvent(event, context)`** — one host hook for `join`, `leave`
  (with a reason: `left` / `expired` / `refused` / `dropped`) and `area`
  (from `areaOf(state, peer)`, on change only). A transaction like an
  action handler, run after the causing frame, including the host's own
  player; throws are discarded and counted, and runaway chains stop at
  `MAX_EVENT_ROUNDS`.
- **Inventory bones** — `Inventory` (item id → count), `addItems`,
  `removeItems`, `countItems`, `hasItems`, `inventoryOf`,
  `parseInventory`, `onlyOwn`, with optional `maxKinds` / `maxCount`
  rules and a typed `InventoryError`. Trading is not included.
- **Lobbies.** `createLobby()` hosts a store with the host's own
  player (`lobby.self`), a room code, a shareable link, presence
  (`players()`, `subscribePlayers`), capacity (the host counted) and
  immediate kicks; `listLobbies()` lists a game's public lobbies;
  `joinLobby()` joins by code, link or listing. Discovery is capability
  tags in the host's signed announcement — no new protocol. Records are
  bounded (256-byte `info`, 512-byte tag) and validated when read; a
  code claimed by two nodes is refused as `ambiguous`; unlisted lobbies
  publish only a hash of their code.
- **`hostPlayer(host, { audience })`** — the hosting node's own player,
  with the handle shape `joinStore` returns. A node cannot join its own
  store, so every game whose host also plays wrote a wrapper around the
  handlers; this replaces it and holds the host's player to parity with
  a replica: the host's `authorize` with its own node id as `peer`,
  input and output validation and the result budget inside one
  transaction, the wire's value rules, and `getState()` as the
  projection for its audience rather than the raw document.
  `HostedStoreHandle` now carries its `definition` and its action and
  input types.
- **`projectFor(state, { peer, audience })`** — a per-player
  projection, given to `hostStore` instead of `project`, for views that
  depend on who is looking (your own hand). Computed once per distinct
  player and audience; a player whose view did not change is sent
  nothing. Exactly one of `project` and `projectFor` is accepted, in the
  types (`HostProjection`) and at construction (`invalid-data`).
- **`@net-mesh/browser/local`** — `createLocalMesh()`, several nodes in
  one page with no anchor and no network, each a `StoreTransport`. The
  store on top is the real one; delivery is a function call and the
  peer is assigned rather than proved. Local nodes also `announce` and
  `query` in the real descriptor shape, with the leaf's lease (another
  node's announcement only, expiring after 300 s by default), so
  discovery code runs offline. For building game logic first;
  the demo's `demo/local-mesh.js` is replaced by it.

## The initial surface (developed for 0.36, first published in 0.37.0)

### Added

- **The game store.** `defineStore()`, `hostStore()` and
  `joinStore()`: one authoritative document served to replicas over a
  mesh stream. A node may host several stores of one definition, so
  each names itself — `hostStore({store})` declares an address and
  `joinStore({store})` asks for one; both default to the definition
  id. The address rides on the `join` frame, because every host store
  on a node sees every frame and a join names no handle. Two stores
  answering to one name on one transport is refused at construction.
  Each store serves with audience projections, correlated actions,
  coalesced inputs, chunked snapshots and a replica that recovers a
  lost manifest or a stalled assembly by asking again. `StoreError`
  carries the code a caller branches on. See `demo/README.md` for the
  worked example and the vocabulary.
- **`@net-mesh/browser/three`.** `bindEntities()` — a subpath export
  that reconciles a store's entity map into any scene graph with
  `add`/`remove`, skipping entities whose reference did not change and
  removing what left the world. It imports nothing from `three`: the
  types are structural, so the package gains no renderer dependency
  and the binding drives a `THREE.Scene` or a test double equally.

- **The package.** `connect()`, `BrowserNode` (`call`, `subscribe`,
  `publish`, `openStream`, `announce`, `query`, `signal`, `enroll`,
  `isEnrolled`, `anchorIdHex`, `nodeIdHex`, `counters`, `close`),
  `LeafStream`, and a
  typed event surface (`on`, `onEvent`, `events()`) over the
  `net-mesh-leaf` wasm node. `query` resolves parsed descriptors
  (`{ nodeId, entityId, capabilities, rtcAddr, noisePubkey, version }`)
  and `counters()` parsed counters, both with `u64`s as exact strings.

- **`openSession()` and `MeshSession`** — §8's leader/follower surface:
  one node per origin, elected by Web Lock, with every tab driving it
  through the same API. `role()`, `generation()`, `fingerprint()`,
  `scope()`, `interruptionMs()`, `onLifecycle()` and the five lifecycle
  events (`leader_changed`, `subscription_restored`, `leader_lost`,
  `generation_fenced`, `not_leader`) on top of the direct surface's
  operations. `counters()`, `isEnrolled()` and `openStream()` are
  promises here because on a follower the work happens in another tab.
  Prefer it over `connect()`: two tabs calling `connect()` on one origin
  are two nodes contending for one identity.

- **Typed errors mirroring `net_leaf::error`.** Every rejection is a
  `LeafError` subclass whose `.message` is verbatim the Rust `Display`
  text and whose `.kind` is one flat, stable string per Rust variant
  (`wire`, `session`, `control-plane`, `identity`, `not-leader`,
  `ice-timeout`, `udp-blocked`, `channel-closed`, `rtc-unsupported`,
  `rpc-refused`, `rpc-timeout`, `session-lost`, `leader-lost`,
  `rpc-indeterminate`, `rpc-malformed`). An unrecognised message
  becomes `UnknownLeafError`
  rather than being folded into a near neighbour.

- **The `udp-blocked` classification, with its evidence.** An ICE
  failure surfaces as `ice-timeout` unless two observations hold
  together: the anchor answered its HTTPS bootstrap, and a STUN binding
  to the `rtc_addr` that anchor published went unanswered.
  `classifyRtcFailure()` is the pure rule; `probeStunBinding()` and
  `probeBootstrapReachable()` produce the observations. Supply
  `connect({ anchorRtcAddr })` when the page knows the anchor's address
  before its first `connected` event; `connect({ failureTyping: {
  probeOnIceTimeout: false } })` switches the probe off, which means
  `ice-timeout` always.

- **Custodial identity.** `connect({ entitySecretHex, noiseSecretHex })`
  (32 bytes of hex each) makes the leaf build its identity from those
  secrets instead of generating one, so two pages given the same pair
  are the same node id. `noiseSecretHex` is read only alongside
  `entitySecretHex`. An unusable option — a secret that is not 64 hex
  digits, or
  `noiseSecretHex` without its entity half — rejects with
  `IdentityError` before the leaf is called, never falling through to a
  generated identity.

- **`npm run size`** — raw and gzipped bytes for the wasm, the
  wasm-bindgen glue, the ESM directory and the single-file bundle, with
  `SIZE <artifact> raw=<n> gz=<n>` lines for CI, a comparison against
  the S0a baseline, and `--assert` / `--require-leaf` exit codes.

### Fixed

- **Several stores on one node no longer refuse each other's players.**
  Every hosted store sees every frame, and a store that did not know a
  handle answered `closed` for it. With two stores of one definition on a
  node (the `store` option, for example two regions of a world), a player's
  action could be refused by the wrong store. Now only the store that issued
  the handle answers, and a handle no store issued gets a single `closed`.

- **A refused `act` or `setInterest` no longer raises an unhandled
  rejection.** When the refusal arrived while the request's `send` was still
  pending (a native host answers that fast), the request's promise rejected
  before anything was listening. The caller still got the error, but the page
  also saw `unhandledrejection`.
- **`connectPeer` is idempotent on a healthy direct pair.** It resolves
  `{ type: 'direct' }` with the live dialog and sends nothing. Before this,
  it made a fresh offer whose connection replaced — and closed — the working
  link under the peer. The pair still read as direct while every send to it
  was refused. This hit any library that calls `connectPeer` before opening a
  stream (netcode, lobbies). The same holds for `openSession().connectPeer`:
  the follower asks the leader through a new proxied reading. A leader from an
  older release doesn't answer it, and the follower then offers as before.

### Changed

- **A stream terminal's final body is no longer dropped.** A completion
  frame carrying a non-empty final body now surfaces as
  `{ done: true, value }` from `next()` — the done item's `value` is
  `Uint8Array | undefined` — and `for await` yields those bytes before
  the loop ends. Previously the value was silently discarded at the
  seam, so a provider's final bytes never reached the page.

- **A peer session is not usable the instant a handshake completes.**
  A node that receives an inbound peer establishment now attributes it
  only after the initiator's signed establishment proof verifies
  against the identity in its announcement, so there is a brief window
  in which the peer is connecting but not yet connected. A page sees
  this only as `connectPeer`/`acceptPeer` resolving a few milliseconds
  later; what changed is that a peer claiming an identity it does not
  own never reaches your application at all. Nothing in the public API
  moved, and no page supplies keys — the implementation resolves them.

- **`NodeDescriptor.nodeId` is decimal; `connectPeer()` takes
  16-digit hex.** These were always different spellings and the
  documentation wrongly equated them, which is a data-loss trap: a
  decimal string can be a valid-looking hex length and address a
  different node. The types and docs now say so and a conversion is
  provided. Deliberately NOT normalized silently — a peer id you did
  not mean is worse than an error you can see.

- **`candidateError` survives to the status surface.** It was emitted
  by the leaf and discarded by the TypeScript parser, leaving a
  console warning as the only trace of an ICE candidate the browser
  refused. It is machine-readable again.

- **Trickle candidates are retained across the phases that used to
  drop them** — a candidate arriving before the page accepts an offer,
  or before an answer makes a remote description usable, is held under
  the dialog that authorized it and applied when it can be, bounded at
  32 per queue. Previously such candidates were spent on a call that
  could only fail, which cost connectivity on paths where the winning
  pair arrived early.

- **`retryReport()` reports what the policy will actually do**, and
  gains `discardedUnarmed`. The ICE-failure watcher previously acted
  while the report said retry was unarmed, and a node that had been
  both offerer and answerer for one peer stayed eligible to initiate
  repair from both ends.

- **Iterators returned by a direct `BrowserNode` now complete when
  `close()` is called.** A consumer sitting in
  `for await (const bytes of stream)` leaves the loop and one awaiting
  `iterator.next()` resolves `{ value: undefined, done: true }`;
  `onMessage` listeners are dropped. Previously `node.close()` closed
  the wasm node and left every iterator it had handed out parked
  forever, because the wasm side stops calling `on_message` and
  nothing else could end the queue. Opening a stream on a node that
  is already closed is now visibly a typed `SessionError`
  (`kind: 'session'`,
  `session: the node is closed: it no longer holds this origin's identity`)
  rather than a handle that silently sends nothing.

  This is a **behaviour change** for code that relied on an iterator
  outliving its node, or on a `for await` loop parking until some
  other mechanism tore it down: that loop now finishes. Nothing new
  is thrown at the consumer — the terminal is the normal end of
  iteration — so a loop that already handles "the stream ended" needs
  no change, and one whose only exit was an `AbortController` can drop
  it.

  **`MeshSession` already behaved this way and is unchanged; it is the
  direct path that moved.** The leader-proxied surface has always
  ended its streams on a generation change or a leadership loss,
  because Rust fences a stale handle by the generation it was opened
  under and a consumer parked on a handle that will never emit again
  has to be settled by something. `BrowserNode` was the outlier, and
  the two surfaces now dispose of a stream identically.

- **`BrowserNode.close()` finishes what it latched, and reports what
  failed.** It closes every stream it handed out, then the event
  surface, then the leaf — and each of those is now attempted
  independently. Previously the first stream whose `close` threw
  aborted the loop, and because `close` latches and empties its set
  before starting, nothing could retry: the remaining streams stayed
  open with their iterators parked forever, the event surface kept
  dispatching, the wasm node was never closed, and a second
  `close()` returned immediately.

  If anything did throw, `close()` now throws an **`AggregateError`**
  whose `.errors` are the typed `LeafError`s in teardown order —
  always an aggregate, however many failed, so a caller does not have
  to branch on a shape to discover that one part of its teardown did
  not happen. The ordinary path still throws nothing. This is
  reachable because `LeafWasmStreamLike` is a public interface a host
  may implement; the leaf's own `close` does not throw.

- **A stream delivers its own peer's payloads, not its id's.**
  `stream_data` now carries `peerNode` (and `incarnation`), and a
  stream matches an inbound frame on `(peerNode, streamId)` rather
  than on the id alone.

  A stream id is an application label scoped to a session, so
  `openStream({ peer, streamId })` against two peers under one id is
  an ordinary composition — and the wasm callback is handed the
  node-wide event vector. Keyed on the id alone, both wrappers
  admitted whichever peer's frame arrived first, so two streams under
  one label received each other's bytes and a page that echoed what
  it received amplified one peer's payload onto the other's stream.
  The pair-specific-label workaround pages were told to use is not
  needed for this and was never the fix.

  A host-supplied `LeafWasmStreamLike` that spells no peer
  (`peer_node_hex` is optional) keeps the id-only behaviour: a filter
  that cannot be evaluated must not become one that drops
  everything. If you implement that interface, add `peer_node_hex()`
  — 16 lowercase hex digits, the spelling `nodeIdHex()` hands out —
  to get the peer-keyed delivery.

### Notes for consumers

- **64-bit ids are exact decimal strings**, never JS numbers.
  `channel_hash`, `origin_hash`, `stream_id`, `node_id`, `peer_node`,
  `dialog`, `not_after`, `call_id`, `seq`, `incarnation` and
  `generation` all arrive as
  strings, because `JSON.parse` rounds integer literals above 2^53 and
  a rounded channel hash would match the wrong channel.

- **Event tags are the leaf's vocabulary, verbatim** —
  `channel_message`, not `channelMessage`. Field names are camelCased.
  An unknown tag arrives as `{ type: 'unknown', tag, raw }`.

- **`session-lost` and `leader-lost` are never retried for you.**
  They are surfaced typed, and the caller decides.

- **Stream payloads are decoded here, not encoded twice in Rust.** The
  wasm boundary delivers the node's `stream_data` event JSON to a
  stream's callback —
  `{"type":"stream_data","peer_node":"200","incarnation":"1",`
  `"stream_id":"9","seq":"1","payload":"AQI="}` — and `LeafStream`
  parses and
  base64-decodes it, so `onMessage` and `for await` yield
  `Uint8Array` on the direct and the leader-proxied surface alike.
  The declaration in `src/wasm.ts` used to say `Uint8Array` and the
  argument was forwarded verbatim, so a page received the JSON string.
  If you wired `LeafWasmStream.on_message` yourself, parse it — and
  filter on `peer_node` as well as `stream_id`.

- **`OpenStreamOptions.channelHash` is a `number`**, not a string, and
  must be a whole number in `0..=65535`. Rust reads it as a number;
  the string the old type asked for was read as absent, and the stream
  rode channel hash 0. A string, a fraction or an out-of-range value
  is now a typed error instead of a silently different channel.
  `streamId` stays a decimal or `0x`-hex **string** — and a number
  there is refused rather than ignored.

- **`ConnectOptions.iceServers` is honoured.** The leaf now parses
  real `RTCIceServer` objects (`urls` as a string or an array, plus
  `username`/`credential` for TURN) and configures the
  `RTCPeerConnection` with them. It previously read each entry with
  `as_string`, so every object a page passed was dropped and its
  STUN/TURN configuration never reached the offer. A bare URL string
  is refused rather than accepted as a second spelling.

- **`LeafNode.effective_ice_servers(opts)` and
  `LeafNode.effective_stream_options(opts)`** are static, pure readers
  on the wasm surface that report what `connect()` / `open_stream()`
  would actually use, so the ABI can be asserted against the built
  package without an anchor. `tests/abi_real_package.mjs` does exactly
  that against `dist/` and the `pkg/` beside it.

- **`ConnectOptions.iceServers` now has a working default, and one
  refusal.** Omitted, the leaf gathers against the STUN endpoint the
  anchor announces separately — `stun_addr` on `GET /rtc/anchor`, a
  second UDP endpoint distinct from `rtc_addr` — so the advertised
  configuration works without a page choosing a STUN service. An
  anchor that announces none leaves the connection with no ICE
  servers, which is what it had before. An explicit `iceServers: []`
  is still a caller choosing none, and is honoured: the default turns
  on the key's absence, not on emptiness.

  Supplied entries are honoured verbatim except one, which is now
  `IceServerConflictError` (`kind: 'ice-server-conflict'`) raised
  **before any ICE work**: an entry whose STUN endpoint is this
  connection's own peer RTC endpoint. An anchor's `rtc_addr` is that
  connection's ICE peer, not a STUN server for it, so the connection
  gathers no server-reflexive candidate and times out. It is refused
  rather than silently stripped — stripping turns an explicit
  NAT-traversal configuration into a host-candidate-only attempt
  while appearing to have accepted it. The error carries `entry` and
  `peerRtcAddr`. Detection is endpoint equality only (after
  default-port normalisation); a DNS alias that resolves to the peer
  is not detected, and the announced endpoint is what makes detection
  unnecessary for the configuration Net supplies.

- **`stunUrl` is now `diagnosticStunUrl`.** Same behaviour, honest
  name: it builds the throwaway UDP probe's target out of `rtc_addr`
  and is for `probeStunBinding` only. The old name implied that
  turning `rtc_addr` into a `stun:` URL made it suitable for that
  anchor's own connection — the configuration the leaf now refuses,
  and the one both of this repo's harnesses had adopted. There is no
  alias: update the call site.