# Performance issues, ranked by impact

## Status

**In progress since 2026-12-19** on `LZL0/perf`; see [Progress](#progress). Issue 4
is on hold by the owner's choice. Audited against `master` `ba7005fa3`.

This consolidates the four audit passes and the remediation plan in
[PR #1641](https://github.com/ai-2070/net/pull/1641), plus what is still open
from [`PERF_AUDIT_2026_12_17_STREAMS_AND_NRPC.md`](../misc/PERF_AUDIT_2026_12_17_STREAMS_AND_NRPC.md).
Those passes were static reads with almost no timings. For this document the
cited code was read again and the main costs were timed, which changed the
order a lot:

- **Two of the top three issues are in none of the audits** (2 and 3).
- **Replication is worse than reported.** The cap applies to all replication,
  not only to catch-up.
- **Several findings do not hold**, or cost too little to matter. They are
  listed under [Dropped or downgraded](#dropped-or-downgraded).

Paths are relative to `net/crates/net/`. `net/` stands for `src/adapter/net/`.

## Progress

Newest last. The tables below keep the state as audited.

| Issue | Date | What changed | Proof |
|---|---|---|---|
| 9 | 2026-12-19 | The removal ledger exists only in test and `fixtures` builds | The `org_rpc_streaming` witnesses still read it; a default build has no such field |
| 11 | 2026-12-19 | A closing stripe is encoded on the blocking pool | `offloaded_push_matches_inline_and_yields_while_encoding`: same parity, and the poll returns while it runs |
| 14 | 2026-12-19 | Whole-second expiries are swept once per second, not per 50 ms tick | `the_stream_sweep_runs_once_per_unix_second`, `an_entry_leaves_on_the_first_tick_of_its_expiry_second` |
| 16 | 2026-12-19 | The hash ring is sorted once per membership change | `consistent_hash_shares_one_sorted_ring_per_membership` checks every pick against the definition |
| 19 | 2026-12-19 | `emit` and `emit_batch` serialize straight to bytes. Fields now keep their declared order, where a `Value` sorted them | `a_typed_event_is_encoded_once_and_losslessly` |
| 24 | 2026-12-19 | Cached rows are shared. A hit copies nothing under the lock, and a row is copied only when the reader takes it | `a_hit_shares_the_stored_rows` |
| 29 | 2026-12-19 | The queue listing reads the store once and labels each row by the map it came from | `a2a_caller_identity` checks a live and a retained row that share a key |
| 30 | 2026-12-19 | At most 16,384 (source, destination) pairs are counted | `forwarded_pair_counts_are_bounded` |
| 8 | 2026-12-19 | The heap segment is a list of immutable pieces and an active tail. An append never copies stored bytes, whoever holds a slice of them | `append_under_a_held_slice_extends_the_same_allocation`, `matches_a_flat_buffer_under_random_operations`, `eviction_releases_the_allocations_behind_it` |
| 20 | 2026-12-19 | A copy of an envelope the gate already holds is dropped by a read-only lookup, before its signature is checked | `a_duplicate_is_dropped_before_its_signature_is_checked`, including a forged first copy and a forged shorter path |
| 7 | 2026-12-19 | A fetched chunk over 128 KiB is verified on the blocking pool | `a_large_chunk_is_verified_off_the_ingress_task`, for a good and a bad hash |
| 5 | 2026-12-19 | The signatures of a publisher's own chain are checked once per chain, not once per publish | `a_chain_that_published_once_is_still_gated_on_every_publish`: tampered, widened, expired, revoked and re-rooted chains are refused after a first success |
| 3 | 2026-12-19 | Caps raised 16×: ~200 protected calls/s per caller or external organization, ~3,100/s per node. Expired entries leave in expiry order instead of by sweeping the map. `MeshBuilder::admission_replay` sets the caps from the SDK | `the_default_caps_sustain_190_calls_a_second_per_caller`, `reclaiming_follows_expiry_and_never_touches_a_live_entry` |
| 1, step 1 | 2026-12-19 | Each chunk that advances a replica asks for the next one at once, one request outstanding. Loopback, 1 KiB events: 13.6 KiB/s → 61 MB/s in memory, where the 62.5 MB/s budget holds it, and 4.1 MB/s on disk | `a_chunk_that_makes_progress_requests_the_next_one_at_once` |
| 17 | 2026-12-19 | A disk-backed replica syncs once per heartbeat, for every chunk since the last, and advertises a tail only after that. Loopback, on disk: 4.1 → 45 MB/s | `a_failed_sync_holds_the_advertised_tail_until_a_sync_succeeds` now covers several chunks sharing one sync, and a failed one |
| 22 | 2026-12-19 | `sync_blob` syncs chunk files on the blocking pool, up to eight at once, instead of one after another on an async worker | `sync_blob_fails_when_any_one_chunk_cannot_sync`. Not re-measured |
| 36 | 2026-12-19 | Finding an admission or revocation header walks the header names in place and never scans the body | `request_names_header_agrees_with_the_decoder`. Not re-measured |
| 2, and 1 step 2 | 2026-12-19 | A replica pulls the log as a byte range, up to 256 KiB per round trip, so an event of any size up to 64 MiB replicates. Lost packets are asked for again individually. New dispatch codes `0x24` and `0x25`, used only with a leader whose heartbeat offers them | `events_larger_than_a_packet_replicate`, `full_size_chunks_replicate_to_a_peer`, `a_range_pull_survives_a_lossy_link`, `a_leader_that_predates_ranges_still_replicates_small_events` |
| 6 | 2026-12-19 | The journal keeps the state it last published in memory and parses the file only at open, after a failed write, or when the file changed behind its owner. Every write still rewrites the whole file, so its cost still grows with history that is never pruned | `an_open_journal_does_not_read_its_file_again`, `a_file_changed_behind_the_owner_is_read_not_papered_over`, `a_failed_or_ambiguous_write_is_settled_by_the_file` |
| 3, follow-up | 2026-12-19 | The per-caller and per-organization limits apply only once the guard is half full (for external callers, also half of the external pool). A lone caller on a quiet node can sustain ~1,600 calls/s, or ~1,200 from an external organization. The total and the owner reserve always apply | `a_lone_caller_may_use_half_the_guard_and_the_rest_is_shared`, `an_external_org_may_use_half_the_external_pool_not_all_of_it`, `the_default_caps_sustain_1500_calls_a_second_from_a_lone_caller` |
| 13 | 2026-12-19 | An MCP call reuses the tool's last descriptor, without a round trip, while the provider's announcement still carries the same schema hash, credential status and substitutability. Paid tools are described every time, and so is any tool whose last call did not succeed | `a_repeated_invoke_does_not_describe_again_until_something_changes`: one describe for ten calls; `a_descriptor_is_reused_only_while_the_announcement_vouches_for_it` |
| 25 | 2026-12-19 | Planning looks at each distinct tag once, through the fold's tag index, instead of copying every publisher's tags for each step of a lineage | The existing planner tests. Not timed |
| 26 | 2026-12-19 | A channel's replica set is recomputed only when the capability fold has changed, and its candidates come from the tag index | `the_resolved_set_stands_until_the_fold_changes`. Not timed. On a mesh where some node announces every few hundred ms, only the index helps |
| 27 | 2026-12-19 | An idle batched receiver waits in `poll(2)` instead of sleeping 1 ms. In a Linux container, a packet reaching an idle receiver is delivered in 0.12 ms instead of ~1 ms, and idle wakeups drop from 1,000 to 50 a second | `an_idle_batched_receiver_wakes_for_a_packet`, which the old sleep fails; `wait_readable_reports_data_timeouts_and_a_closed_socket` |
| 33 | 2026-12-19 | A session's packet pool starts empty and makes builders as they are needed | `builders_are_made_when_needed_and_kept` |
| 21, store side | 2026-12-19 | Storing a directory hashes a file of one chunk (up to 4 MiB) once instead of three times, and a larger one twice instead of three times, off the async worker. Fetches still hash independently of the adapter: that is the check that an adapter returned the right bytes | `stored_files_are_addressed_by_their_content`, on both sides of the chunk boundary. Not re-measured |
| 32 | 2026-12-19 | Compaction copies the surviving part of the data file in 1 MiB pieces instead of reading the whole file into memory and copying the tail again | `copying_a_payload_tail_is_exact_at_every_boundary` and the existing compaction tests. It still runs under the file lock |
| 37 | 2026-12-19 | A forwarded packet updates its stream's counters with one lookup instead of two | `forwarding_counts_one_packet_each_way`. Not re-measured |
| 23 | 2026-12-19 | Deleting a chunk no longer fsyncs it first, under both map locks; only a deletion that fails syncs the file that stays. A 4 MiB chunk: 5.0 → 1.0 ms (Windows). The sweep yields to the runtime after each chunk. The unlink itself still runs under the locks, which is what keeps a new reference from landing on a chunk being deleted | `a_deleted_file_is_not_synced_first`. The sync after a failed deletion has no test |
| 31, datagrams | 2026-12-19 | A data packet is offered first to the session that last claimed its source address, and to the others only if that one refuses it. STUN still asks every session, since a check for a new session can come from an address an old one claims. The per-turn scan of every session is unchanged | `a_known_address_asks_only_the_session_that_claimed_it`, `remembered_addresses_are_bounded`. Not timed |
| 38 | 2026-12-20 | Sending a response looks for its large-response header by walking the header names instead of decoding the whole response, and inserts the route in place when the frame has room and no other holder | `response_names_header_agrees_with_the_decoder`, `inserting_a_route_in_place_or_by_copy_gives_the_same_frame`. Not re-measured |
| 39 | 2026-12-20 | Every serve path, not only the unary one, remembers the reply channel of each caller, in the same bounded cache. Response frames are allocated once, at their final size | `reply_channels_are_remembered_per_caller`. Not re-measured |
| 40 | 2026-12-20 | A service call finds its providers, applies its selectors and asks whether it may execute in one read of the capability fold, without searching each provider's tags again | `service_candidates_agrees_with_the_separate_reads`. Not timed |
| 44 | 2026-12-20 | Text with no run of 16 digits goes to `JSON.parse`; the rest to a parser that works on character codes and slices. A 60 KiB snapshot: 0.89 → 0.52 ms with 64-bit ids, 0.84 → 0.18 ms without. `JSON.parse`, which rounds the ids, takes 0.17 ms | `json_lossless.test.ts` compares both paths with `JSON.parse` on what they accept and refuse |
| 45, regex | 2026-12-20 | The expression that protects 64-bit ids is built once, not per event: 1.92 → 1.40 µs for a 1 KiB event. Payloads are still base64 | The existing `browser-ts` tests |
| 46 | 2026-12-20 | The leaf decrypts an inbound packet in the buffer it arrived in, instead of copying it to parse and again to decrypt. A packet that may belong to another session is still copied | `an_owned_packet_is_opened_without_copying_it`. Not timed |
| 47 | 2026-12-20 | A newly dialed peer adds one line to the peer store; a moved or released one still rewrites it. Writers no longer share the temporary file | `a_new_peer_is_appended_and_every_other_change_rewrites`, `concurrent_dials_are_all_recorded` |
| 42 | 2026-12-20 | Task and memory queries order references and copy only what they return. The 10 newest of 10,000 tasks: 1.09 → 0.09 ms, in a model of the loop. Every match is still visited | `agrees_with_a_stable_sort_and_truncate` |
| 43, Deck | 2026-12-20 | The Deck's audit, log, failure and status streams, `watch`, audit queries and ICE simulation read the shared snapshot instead of copying it on each poll. `snapshots()` still copies, since it hands the snapshot over. MeshOS still builds two per 500 ms | The existing Deck tests. Not timed |
| 28, events | 2026-12-20 | On its own branch, PR #1653: three C functions return events as byte records, and Go's `ReadRange`, `Tail` and `RecvShard` use them. Reading 100 events of 1 KiB from Go: 1.52 → 0.029 ms. Node's `poll` moves a payload nothing else holds. Tasks, memories and statistics still cross as JSON | `events_as_bytes_match_the_json_form`, `shard_records_have_the_documented_layout`, `abi_stability_records_test.go` |

## How to read the tables

**Severity** is the effect on a deployment that uses the feature, at default
settings.

| Severity | Meaning |
|---|---|
| Critical | A hard ceiling or an outright failure at ordinary load |
| High | Limits throughput, stalls unrelated traffic, or grows without bound |
| Medium | A clear cost at scale or in one feature |
| Low | Real but small; fix it when already working in that code |

**Difficulty** is about risk and reach, not hours.

| Difficulty | Meaning |
|---|---|
| Easy | Contained change, no contract or ordering question |
| Medium | Touches concurrency, caching or a security check; needs new tests |
| Hard | Changes a wire format, a storage format or a core structure |

**Evidence** says how far to trust the uplift.

| Label | Meaning |
|---|---|
| **Measured** | Timed for this document; see [Measurements](#measurements) |
| **Prior** | Measured in an earlier document in this repository |
| **Arithmetic** | Follows from constants and control flow in the code |
| **Estimate** | Judgment; measure before relying on it |

## Critical

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 1 | Replication moves at most one ~8 KB packet per 500 ms, per channel | Medium, then Hard | 13.6 KiB/s → ~8 MB/s at 1 ms RTT (~500×), then up to the 62.5 MB/s budget | Measured now; target is arithmetic |
| 2 | An event over 8,021 bytes never replicates, and blocks the channel behind it | Medium for blobs, Hard in general | 0 → works | Measured |
| 3 | The default replay guard allows ~12 protected calls/s per caller, ~199/s per provider | Medium | 12.4/s → set by the new caps; 10–100× is realistic | Measured on the guard; target is an estimate |
| 4 | Every payment operation goes through one file lock and a whole-file rewrite | Hard | ~20–26 ops/s under contention → 10× or more | Prior; target is an estimate |

### 1. Replication is capped at about 16 KB/s per channel

- **Where:** `net/redex/replication_step.rs:264` (one request per tick),
  `net/redex/replication_catchup.rs:79` (one-packet response budget),
  `net/redex/replication_config.rs:66` (500 ms tick).
- **Why it is worse than the audits say:** replication is pull-only. The leader
  never pushes, so new writes also arrive through this path. A channel written
  faster than ~16 KB/s has a replica that falls behind for good.
- **Measured:** 273 events of 1 KiB in 20 s, the same with disk on or off.
- **Step 1 (Medium, no wire change):** when a response advances the tail and
  the leader is still ahead, request the next chunk at once. Keep one request
  outstanding and keep the bandwidth budget. The ceiling becomes 8 KB per round
  trip: ~8 MB/s at 1 ms, ~160 KB/s at 50 ms.
- **Step 2 (Hard, wire change):** send several frames per round, or use a
  reliable stream, so the configured 256 KiB chunk is usable. At 50 ms that
  gives ~5 MB/s.
- **Until then:** `with_heartbeat_ms(100)` is the allowed minimum and gives ~5×.
- **Catch:** step 1 exposes issues 8 and 17. Plan them together.

### 2. Large events never replicate

- **Where:** `net/redex/replication_catchup.rs`, the `EventTooLarge` refusal;
  the replica holds position on it (`net/redex/replication_runtime.rs:2154`).
- **Measured:** 20 events of 9,000 bytes: none arrived in 20 s. A 64 KiB blob
  chunk stored with `MeshBlobAdapter::with_replication` did not arrive in 20 s;
  a 4 KiB chunk took 1.0 s.
- **Why it matters:** a blob chunk is one event of up to 4 MiB, so replicated
  blobs only work when they are tiny. The refusal was a deliberate fix
  (REPL-01) for sending packets no receiver could accept; the missing half is a
  way to send the event. The existing end-to-end test uses a 35-byte payload.
- **Fix:** issue 1 step 2 fixes the general case. Blob chunks could be fixed
  sooner by fetching them through the existing blob transfer engine.

### 3. The replay guard caps protected calls

- **Where:** `net/behavior/org_admission_replay.rs:64` and `:88` (4,096 entries
  per caller and per external organization), `:54` (65,536 per node);
  `net/behavior/org_admission.rs:864` (retention).
- **Why:** each admitted call holds an entry for the proof's 30 s lifetime plus
  300 s of clock skew. Entries are not released when the call finishes.
  4,096 ÷ 330 s = **12.4 calls/s**. One external organization shares the same
  4,096 across all its members.
- **Measured:** one caller offering 100 calls/s is refused from second 41. Over
  20 minutes it averaged 13.7/s, including the initial burst. This was timed on
  the guard, not through a full RPC. Unary and streaming calls share this path.
- **Already known in one place:** `sdk/benches/nrpc_common/mod.rs` raises the
  cap to 8,000,000 so the protected benchmarks can run, and its comment calls
  the limit "real production behavior, not a bench artifact". So the published
  protected-call benchmarks do not show it.
- **Fix (decided 2026-12-19):** raise the caps, sized for a target rate. The
  source calls the current values provisional, pending measurement. Retention
  stays at 330 s: the comment above `retain_until_wall_ns` explains the replay
  attack it prevents. Raising the caps mainly costs memory.
- **Until then:** `MeshNodeConfig::with_admission_replay_config` raises the
  caps on a hand-built core node. The SDK's `MeshBuilder` does not expose it, and
  no use of it was found in the CLI or bindings.

### 4. Payments serialize on one file

- **Where:** `payments/src/policy/store.rs` (`mutate_json`),
  `payments/src/engine/mod.rs:2255` (`publish_billing`).
- **Prior measurements (macOS):** 48 lifecycles/s serially. At 128 concurrent
  callers, ~20–26 attempts/s with a median of 2–3 s. Unrelated payments contend
  as hard as related ones
  ([spend contention](../performance/payments-spend-contention.md)).
- **Fix:** partition the store along the domains in
  [`PAYMENTS_STORAGE_DISPOSITION.md`](PAYMENTS_STORAGE_DISPOSITION.md). That
  document still says implementation is not authorized; the owner authorized
  it on 2026-12-19. No storage engine is chosen yet, so a design comes first.
- **Smaller step (Easy):** `publish_billing` rewrites the whole store again to
  set one flag. Folding it into another write removes one whole-file write per
  payment.

## High

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 5 | Token-gated publish verifies an Ed25519 signature on every call | Medium | 37.8 µs → ~1 µs per publish; ~26,000/s → ~1M/s per task | Measured; target is an estimate |
| 6 | The paid-A2A journal reparses its whole history several times per task | Medium | At 3 MB: ~16 ms of parsing → ~0; grows with history | Prior parse rate, arithmetic |
| 7 | Blob hashing runs on the single ingress task | Medium | Removes a 0.70 ms (4 MiB) to 2.9 ms (16 MiB) stall for every peer | Measured |
| 8 | A Redex append copies the whole live segment if any reader holds a slice | Hard | 20 ms (64 MiB) or 82 ms (256 MiB) → under 1 µs | Measured |
| 9 | The protected-call removal ledger is never pruned | Easy | Stops a leak of 57+ bytes per call, ~1 GB/day at 199 calls/s | Arithmetic |
| 10 | JetStream polling makes one broker round trip per event | Medium | 100 events at 1 ms RTT: ~102 ms → ~2 ms (~50×) | Arithmetic |
| 11 | Erasure-coded stripe close runs on an async worker | Easy | Removes a ~44 ms stall per 40 MiB stripe | Measured |
| 12 | One send syscall per packet, and one task for all ingress | Hard | Sending is ~30% of RPC CPU; the recoverable part is unknown | Prior |

**5. Publish authorization.** `net/mesh.rs:50363` (`publish_many`) reaches
`verify_authorizes`. Cost is per call, not per event in a batch, and each extra
link in a delegated chain adds ~25 µs. `verify_authorizes_presigned` already
exists for subscribers. Remember that an exact chain passed full verification,
then use it. It still checks expiry, revocation, roots and scope every time.
Never key that memory by issuer or channel alone.

**6. A2A journal.** `sdk/src/a2a_journal.rs:2649`, `sdk/src/mesh_a2a.rs:1689`. One
paid prepare does three full loads and one full rewrite. Nothing in the SDK
calls `prune`. The journal has an exclusive owner, so keep the state in memory
and keep the fsync and atomic rename.

**7. Blob hashing on ingress.** `net/dataforts/blob/transfer.rs:644`. Hash each
frame as it arrives, or offload the final hash. Only the hash moves; the check
stays mandatory.

**8. Redex copy on append.** `net/redex/segment.rs:119`. The copy happens under
the file lock, so it blocks every reader and writer. A replication leader reads
slices, so fixing issue 1 makes this more frequent. Use immutable chunks instead
of one growing buffer.

**9. Removal ledger.** `net/cortex/rpc.rs:4857` and `:5773`. Its only reader is
an accessor that only tests call. One of those is an integration test
(`tests/org_rpc_streaming.rs`), so gate it on the `fixtures` feature or bound its
size; `#[cfg(test)]` alone would break that test. Raising the caps in issue 3 speeds up this leak, so fix it
first.

**10. JetStream.** `src/adapter/jetstream.rs:797`. A poll for 100 events makes
101 fetches plus one `info()` call. Use a batch fetch. Opt-in feature.

**11. Erasure stripes.** `net/dataforts/blob/erasure.rs:555`. Encoding a 10+4
stripe of 4 MiB chunks took 41.6 ms (~960 MiB/s) and hashing the parity 2.8 ms.
Moving it off the async worker is easy. A SIMD encoder would also raise the
encode rate, which was not tested.

**12. Packet I/O structure.** Known since the June audits. Profile on Linux
before choosing between batched sends and sharded ingress.

## Medium

| # | Issue and place | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 13 | MCP calls `describe` before every tool call (`adapters/mcp/src/serve/gated.rs:117`) | Medium | Saves one of two round trips per call, up to ~50% for fast tools | Arithmetic |
| 14 | Capability-parts housekeeping scans everything every 50 ms (`net/capability_parts.rs:198`) | Easy | 30% → ~1.5% of a core at 20,000 origins; nothing to gain below ~1,000 | Prior, arithmetic |
| 15 | Stream-grant packets are sent nearly one per data packet (`net/mesh.rs:37483`) | Medium | Up to ~15% of RPC CPU; may cost latency | Prior |
| 16 | Consistent-hash selection rebuilds and sorts its ring per call (`net/behavior/loadbalance.rs:1374`) | Easy | 239 µs → ~1 µs at 50 endpoints (~200×); that strategy only | Measured; target is an estimate |
| 17 | Replicas fsync three files per chunk, even under `FsyncPolicy::Never` (`net/redex/replication_catchup.rs`) | Medium | After issue 1: caps a disk channel at ~4.5 MB/s; with 256 KiB chunks, ~140 MB/s | Measured |
| 18 | Protected relay hops compute a full-packet BLAKE2s MAC twice (`wire/src/route_hop.rs:150`) | Hard | 19.2 µs → ~2.8 µs per 8 KB packet; ~415 MB/s → ~2.8 GB/s per core | Measured |
| 19 | Rust SDK `emit` builds a JSON tree, then serializes it again (`sdk/src/net.rs:118`) | Easy | 699 → 119 ns per small event (5.9×), serialization only | Measured |
| 20 | Scoped announcements verify a signature before the duplicate check (`net/behavior/org_scoped_relay.rs:816`) | Medium | ~25 µs saved on the ingress task per duplicate | Measured |
| 21 | Blob store and fetch hash the same bytes two or three times (`net/dataforts/dir.rs:426`, `blob/dispatch.rs`) | Medium | ~0.18 s per GiB for each pass removed | Measured |
| 22 | `sync_blob` fsyncs chunks one by one on an async worker (`net/dataforts/blob/mesh.rs:4187`) | Easy | ~0.46 s of blocking per GiB → off the worker, and several at once | Measured |
| 23 | Blob GC deletes directories while holding two map locks (`net/dataforts/blob/refcount.rs:370`) | Medium | Removes lock stalls the length of a delete | Not timed |
| 24 | MeshDB cache hits deep-copy every row under a global lock (`net/behavior/meshdb/cache.rs:363`) | Easy | 1.2 ms → ~1 µs at 10,000 rows of 256 B | Measured; target is an estimate |
| 25 | MeshDB planning scans every publisher, repeatedly for lineage (`net/behavior/meshdb/planner.rs:1111`) | Medium | Cost drops from all publishers to matching ones | Not timed |
| 26 | Replica placement is recomputed every 500 ms per channel (`net/redex/replication_placement.rs`) | Medium | Removes idle work of channels × publishers × tags | Not timed |
| 27 | The Linux batched receiver sleeps 1 ms when idle (`net/transport.rs:881`) | Medium | Up to 1 ms less latency; 1,000 fewer wakeups/s | Arithmetic |
| 28 | Go, Node and C paths move payloads as JSON, hex or base64 (`src/ffi/mesh.rs:2423`, `src/ffi/cortex.rs:1411`, `bindings/node/src/lib.rs:746`) | Medium | Removes 33% (base64) or 100% (hex) size overhead and 2–5 copies | Arithmetic |
| 29 | A2A queue listing reloads the store once per key (`payments/src/flow/a2a/json.rs:511`) | Easy | N + 2 loads → 1; at 1,000 keys and 3 MB, ~5.5 s → ~6 ms | Prior parse rate, arithmetic |
| 30 | WebRTC anchors keep a counter per (source, destination) pair forever (`net/mesh.rs:33624`) | Easy | Stops unbounded growth keyed by a field the peer controls | Not timed |
| 31 | The RTC driver scans every session per turn and per datagram (`net/rtc/driver.rs:2228`) | Medium | O(sessions) → O(1) per datagram on busy anchors | Not timed |
| 32 | Redex compaction reads the whole data file into memory under the file lock (`net/redex/disk.rs:1594`) | Medium | Removes a stall and a memory spike the size of the file | Not timed |
| 33 | Each peer session reserves 64 packet buffers of 8 KiB up front (`wire/src/pool.rs`) | Easy | Up to ~512 KiB reserved per peer; resident only once touched | Arithmetic |

Notes on these:

- **14:** run the expiry scans only when the second changes. Receiver windows
  still need the 50 ms tick.
- **15:** ACK piggybacking stays ruled out (owner decision, 2026-12-17). Only
  short batching of grants is open.
- **17:** the comment above the call says `sync()` does nothing under
  `FsyncPolicy::Never`. The code has no such check. Decide which one is right.
- **18:** needs a wire version. The gain is for large packets; at 1 KB, keyed
  BLAKE3 is only ~1.5× faster.
- **19:** `net_ingest` and `net_ingest_batch` in the C ABI do the same double
  work.
- **21:** keep independent verification for adapters that are not built in.
- **24:** the plan key is also serialized to a new buffer on every query.
- **26:** every replicated blob chunk is its own channel with its own runtime,
  so this cost multiplies with chunk count.

## Low

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 34 | Retransmit tick walks every stream three times per 25 ms | Medium | 0.14% of a core at 1,000 idle streams, 1.1% at 10,000; saves up to two thirds | Measured |
| 35 | Reliable streams take extra locks and small allocations per packet | Medium | ~100–200 ns per packet | Estimate |
| 36 | Admission-header check scans the whole request body | Easy | 0.11 µs at 256 B, 3.6 µs at 8 KB, per scan | Measured |
| 37 | Router records in and out statistics separately | Easy | Up to ~60 of ~100 ns per forwarded packet | Prior |
| 38 | nRPC responses are decoded and copied again before sending | Easy | ~150–200 ns per response | Measured |
| 39 | Streaming replies rebuild the reply channel per chunk | Easy | 216 ns per chunk, ~2% of a core at 100,000 chunks/s | Measured |
| 40 | `call_service` reads the capability fold twice | Easy | One scan instead of two; also closes a consistency gap | Not timed |
| 41 | `DropOldest` ingest clones the payload handle on every push | Easy | ~11 ns per event, on a ~100 ns push | Measured, prior |
| 42 | Cortex queries clone and sort all matches before applying `limit` | Medium | O(matches) → O(limit) clones | Not timed |
| 43 | MeshOS builds two snapshots per 500 ms; Deck streams deep-clone one per 100 ms | Easy for Deck, Hard for MeshOS | Deck can use the existing `load()` | Not timed |
| 44 | TypeScript lossless JSON parser is ~9× slower than `JSON.parse` | Easy | 1.5 ms → nearer 0.15 ms per 69 KiB snapshot | Measured |
| 45 | Browser events are parsed with a new regex and base64-decoded | Easy, then Medium | 0.4 µs per event with a fixed regex; ~3 µs with a binary path (1 KiB) | Measured |
| 46 | Browser leaf copies inbound packets, and copies again to decrypt | Easy | Two packet-sized copies per datagram | Not timed |
| 47 | Redial store rewrites synchronously on each new dial | Easy | O(N²) → O(N) lines written while connecting N peers | Arithmetic |
| 48 | Sensing-leader rescan, announcement re-encoding, RTC reassembly sweeps | Medium | Small; sensing coalescing is off by default | Not timed |
| 49 | Greedy cache spawns a task per event; overflow targets scan all publishers | Medium | Only with those features on | Not timed |
| 50 | Org-revocation state is reread and rewritten per change | Medium | Rare operation | Not timed |
| 51 | Cortex checkpoint save loads the previous checkpoint in full | Easy | Halves the I/O of a rare operation | Not timed |

## Dropped or downgraded

Do not spend time on these without new evidence.

| Audit claim | What was found |
|---|---|
| `ReplayGuard::admit` scans all entries on every protected call | **False.** `ReplayGuardModel` is `#[cfg(test)]`. Production uses `AdmissionReplayGuard`, which only sweeps when a cap is full. Its real problem is issue 3. |
| `parseJsonLossless` is quadratic on numbers | **False on V8.** Time grew linearly from 7 KiB (0.27 ms) to 1.4 MiB (23 ms). A constant factor remains (issue 44). |
| `BatchWorker::flush` churns tens of MiB/s | **Negligible.** The buffer is reserved, not written: 105 ns against 31 ns, about 100 times a second. |
| Browser `HandleLedger` sorts the whole ledger per action | **Negligible.** The ledger is capped at 32 entries. |
| A fresh 8 KiB allocation per packet is a hot cost | **Small.** 27 ns on the benchmark machine. |
| `org_request_digest` copies are a hot cost | **Small.** 0.3–2.9 µs beside an estimated 160–250 µs of signature checks on the same call. |
| Payment quotes are verified more than once | **True but small.** ~25 µs each beside milliseconds of file I/O (issue 4). |
| `NetProxy` ignores `track_latency` | **Not on a live path.** `NetProxy` is exported, but no use was found outside its own module and tests. |
| Blob tree reads would speed up with `buffered(16)` | **Not by itself.** `fetch_chunk` reads locally and hashes without yielding, so the hash must move to the blocking pool first. |
| Every packet writes liveness state | **Overstated.** It is two map reads; writes are rate-limited by design. |

Signature checks on org-protected calls are the largest CPU cost on that path.
[`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md) covers
them, so they are not ranked here.

## The slices

Each slice leaves the tree working. Re-check the code first, and measure before
and after.

| Slice | Issues | Proof |
|---|---|---|
| A. Quick wins | 9, 11, 14, 16, 19, 24, 29, 30 | One before/after measurement each; existing tests stay green |
| B. Replay guard caps | 3 (after 9) | One caller sustains the chosen rate for longer than the retention window; replays are still refused |
| C. Replication step 1 | 1, with 8 and 17 | A second request goes out with the heartbeat paused; loopback rate recorded; appends stay fast while the leader reads |
| D. Blob replication | 2 | A 4 MiB chunk replicates end to end |
| E. Publish authorization | 5 | Expired, revoked, wrong-root and wrong-scope chains are refused after a first success |
| F. Ingress stalls | 7, 20 | Another peer's latency stays flat during a 16 MiB verify; a forged frame never primes the duplicate gate |
| G. A2A journal | 6 | Prepare time stays flat as history grows; crash-recovery tests pass |
| H. Replication step 2 | 1, 2 | Large backlog test and an old-peer compatibility test |
| I. Payments storage (design first) | 4 | The invariants in the disposition document |
| J. By workload | 10, 12, 13, 15, 18, 21–23, 25–28, 31–33 | Profile the affected workload first |

Low items ride along with whichever slice touches their code.

### Decisions

Made by the owner on 2026-12-19.

1. **Replay guard (3):** raise the caps and leave retention alone. Issue 9 lands
   first, because higher call rates make that leak grow faster.
2. **Payments storage (4):** authorized. It starts with a design that picks the
   storage engine and keeps the invariants in
   [`PAYMENTS_STORAGE_DISPOSITION.md`](PAYMENTS_STORAGE_DISPOSITION.md).
3. **Wire changes (1 step 2, 18):** replication goes first. Issue 18 waits until a
   protected relay is shown to be CPU-bound.

The replay caps were raised 16 times. No call rate needs choosing: the total
bounds memory (~300 MiB, ~3,100 calls/s per node), and the owner decided the same
day that the per-caller and per-organization limits apply only once the guard is
half full. `MeshBuilder::admission_replay` overrides all of it.

Still open: the release that carries the replication wire change (1 step 2). It
needs no coordination: a replica only uses it with a leader that advertises it,
and a mixed pair behaves as before.

## Measurements

Taken 2026-12-19 on a Ryzen 9 5950X, Windows 11, release builds. Medians of
seven runs for the micro-costs; the publish figures are medians of five. The
replication runs were one 20 s window each.

- **Against the real crate** (thin LTO, `redex-disk` and `fixtures` added to the
  default features): replication, blob replication, replay guard, Redex append,
  publish, channel naming, response decode, request digest, MeshDB cache and
  load balancer.
- **Standalone, same library versions:** Ed25519, BLAKE3, BLAKE2s, erasure
  coding, fsync, allocation and JSON costs. The stream walk (34) is a model of
  the loop, not the loop itself.
- **JavaScript:** Node 26. The JSON parser was the repository's own source; the
  event parse used the same regex shape with a shorter key list.

| Measured | Result |
|---|---|
| Replication, 1 KiB events, default heartbeat | 13.6 KiB/s |
| Publish, no subscribers, open / token-gated | 0.12 µs / 37.8 µs |
| Redex 1 KiB append, reader holding a slice: 16 / 64 / 256 MiB live | 4.7 / 20 / 82 ms |
| Ed25519 verify | 24.6 µs |
| BLAKE3, 4 MiB / 16 MiB | 0.70 ms / 2.9 ms |
| BLAKE2s MAC / BLAKE3, ~8 KB | 9.6 µs / 1.4 µs |
| Append plus three fsyncs, 8 KB / 256 KiB | 1.76 ms / 1.83 ms |
| Load balancer at 50 endpoints, round robin / consistent hash | 0.72 µs / 239 µs |

### After the fixes

Same machine and harness, 2026-12-19. One 20 s window per replication row.

| What | Before | After |
|---|---|---|
| Replication, 1 KiB events, in memory | 13.6 KiB/s | 61,400 KiB/s |
| Replication, 1 KiB events, on disk | 13.6 KiB/s | 62,500 KiB/s |
| Replication, 64 B events, in memory | not measured | 52,300 KiB/s |
| Replication, 9,000 B events | none arrived | 61,800 KiB/s |
| A 4 MiB replicated blob chunk | not attempted; 64 KiB never arrived | 1.0 s, most of it waiting for the next heartbeat |
| One caller offering 100 protected calls/s for 20 minutes | refused from second 41 | never refused |
| Token-gated publish, no subscribers | 37.8 µs | 0.33 µs |
| Redex 1 KiB append, reader holding a slice, 256 MiB live | 82 ms | 0.6 µs |
| A2A journal lookup, 3 MB of history | 12.5 ms | 0.05 ms |
| A2A journal write, 3 MB of history | ~245 ms, 222 ms of it the first read of the file just written (Windows) | 12 ms |

Replication is now held by its default bandwidth budget, 62.5 MB/s (about
61,000 KiB/s; short runs also spend the initial credit). The other landed
fixes were tested but not timed again.

**Limits.** Loopback has no real latency or loss. Fsync and allocator costs
differ on Linux. The harness is not committed; slice C should add a replication
throughput benchmark, since the repository has none.

## Risks

- **Security checks that look like overhead.** Issues 3, 5, 7, 20 and 21 all sit
  on one. Each needs a test proving that bad input is still refused.
- **Moving a stall instead of removing it.** Offloading (7, 11, 22) can fill the
  blocking pool. Bound the concurrency.
- **Fixes that expose each other.** 1 exposes 8 and 17; 3 speeds up 9.

## Not in scope

- ACK piggybacking (ruled out by the owner, 2026-12-17).
- Dec 17 findings 1–3 and the peer scan, which are already fixed.
- Correctness bugs that are not about performance, except issue 2, which shares
  its fix with issue 1.

## Where each audit finding went

Pass numbers follow the PR: 1 = replication, ingress and storage; 2 = follow-up;
3 = third pass; 4 = fourth pass.

| Audit section | Here |
|---|---|
| 1 §1 · 1 §2 · 1 §3 | 1 · 7, 20, 48 · 6 |
| 1 §4 · 1 §5 · 1 §6 | 36, 38, 39 · 14 · 4, 32 |
| 1 §7 · 1 §8 | 41, dropped · 15 |
| 2 §1 · 2 §2 · 2 §3 · 2 §4 | 34, 35 · 18, 37 · 27 · 5 |
| 2 §5 · 2 §6 · 2 §7 | 25, 40 · 24 · 9 |
| 2 §8 · 2 §9 · 2 §10 · 2 §11 | 8, 21 · 43 · 4 · 13 |
| 3 §1 · 3 §2 · 3 §3 | dropped · 19, 28 · 16, 26 |
| 3 §4 · 3 §5 · 3 §6 · 3 §7 | 49, 50, dropped · 24, 25 · 43 · 42 |
| 3 §8 · 3 §10 | 4, 29, dropped · 46 |
| 4 §1 · 4 §2 · 4 §3 | 10 · 44 · 33, 45, 46, dropped |
| 4 §4 · 4 §5 · 4 §6 | 30, 31, 47, 48 · dropped · 11, 17, 22, 23, 25 |
| 4 §7 · 4 §8 · 4 §9 | 29, 51 · 28 · 12 |

**Not re-checked.** These were not verified or ranked: Python Deck snapshot
parsing and Deck `BlobsTail` (4 §2.2–2.3), browser store diffs (4 §3.4), leaf
timers and announcement signing (4 §3.5), aggregator query-client clones
(4 §6.3), MCP catalog fingerprints (4 §7.4), the Go nRPC, inbox and dedup
copies (4 §8), and the sensing-leader sweep allocations (3 §4.2). The
remaining sub-items inside the sections above are small and follow the same
pattern as the issue they map to.
