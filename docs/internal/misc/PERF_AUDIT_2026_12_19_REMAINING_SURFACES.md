# Performance audit: the surfaces the ranked plan did not reach (2026-12-19)

Written at `LZL0/perf` `48babd4b4`. Line numbers refer to that commit. Paths are
relative to `net/crates/net/` unless they start with `docs/`; `net/` stands for
`src/adapter/net/`.

[`PERF_ISSUES_RANKED_PLAN.md`](../plans/PERF_ISSUES_RANKED_PLAN.md) ranks issues
1–51. This audit looked where that plan and the earlier audits looked least and
found 62 more. **They are numbered 52–113 so the two lists can be merged.**
What has been fixed since is under [Progress](#progress).

- **Five are Critical.** Three of those were reproduced today (52, 53, 56).
- **Three change what the ranked plan says about fixed issues** (5, 14 and 34);
  see [Effect on the ranked plan](#effect-on-the-ranked-plan).
- **Most costs are arithmetic, not timings.** Only the rows marked *Measured*
  were run.

## Progress

Newest last. The tables below keep the state as audited.

| Issue | Date | What changed | Proof |
|---|---|---|---|
| 56 | 2026-12-20 | The retention sweep and `skip_to` move an in-memory file's survivors back to offset 0, as they did for a file on disk | `retention_rebases_an_in_memory_file`, `skip_to_rebases_the_segment` |
| 111 | 2026-12-21 | A first open builds its file under a gate for its name, not under the map's shard lock, so recovery's read and checks no longer hold up other names in the shard, their reopens and `get_file` included. Openers of the same name still wait and find one file. `close_and_unlink_file` takes the same gate, so it cannot delete a directory a first open is reading | `a_first_open_builds_without_holding_the_map`; `test_regression_concurrent_first_open_does_not_double_build` still builds once. Not timed |
| 84 | 2026-12-21 | A shard's drain worker that finds the ring empty parks, in the same locked section as the pop, and the next push wakes it; shutdown wakes every parked worker, and a 250 ms fallback bounds anything else. The "100 µs" sleep it replaces was 1.2 ms on Linux and ~15 ms on Windows: ~830 idle wakeups a second per shard on Linux, and that much added to the first event after a quiet period. `lossy_shutdown_reconciliation_clears_was_lossy_when_drain_catches_up` now orders on its adapter's flush instead of on teardown being slow | `a_push_wakes_the_parked_drain_worker` |
| 67 | 2026-12-22 | A parts housekeeping pass costs what changed, not what is held. The receiver keeps the set of incomplete streams and the repair client looks at those alone; the entry store keeps the set of changed origins; the repair state is pruned once a second, on the org plane too; and after a rebuild only the rebuilt origins' ownership is rechecked. An idle pass over 5,000 origins went from 8.7 ms to 0.08 ms (dev build). A keep-alive still rebuilds its own origin's union (106) | `a_pass_looks_only_at_what_is_incomplete_or_changed`, and every receiver test checks the incomplete set against a full walk |
| 63 | 2026-12-20 | The receive path enforces `max_streams` as packets create streams, at most 1/16 over it. An eviction pass picks all its victims in one walk and logs one warning | `streams_created_by_arriving_packets_stay_near_the_cap`, `cap_eviction_takes_the_oldest_streams_in_one_pass`. Not timed |
| 87 | 2026-12-21 | A submit that puts a packet into a peer's empty send queue ends the RTC driver's socket wait, so the packet goes out at once instead of after up to 5 ms. Only the first packet of a burst wakes the driver. Capping each read at 5 ms is unchanged: it still paces signals and session timers. A cap on the packets sent per turn was not the delay it looked like: the receiver's SCTP acknowledgements wake the sender between turns | `a_queued_packet_does_not_wait_out_the_drivers_read`, which holds both drivers in 10 s reads. Not timed |
| 99 | 2026-12-22 | A filtered poll searches an event's raw bytes for the string its filter needs before parsing it, so a typed channel's subscriber parses its own channel's events and skips the rest (`RawCheck`). Events that could spell the string with an escape, or do not look like whole JSON, are still parsed, so torn events are still logged. Each subscriber still reads every event from the adapter | `the_raw_check_never_rules_out_a_match` |
| 61 | 2026-12-21 | The receive task queues an accepted pingwave instead of sending it to every other peer; a forwarder task wakes on the first one, gathers for 50 ms and sends under the same per-peer rules. A peer that announces `net.pingwave.batch@1` gets up to 16 per datagram (magic `0x5750`); any other peer gets one per datagram, as before. A hub's sends per peer go from one per accepted pingwave to about one per 50 ms. The wait adds up to 50 ms per hop to route learning and to the latency the route tie-break averages | `a_batch_round_trips_and_nothing_else_reads_as_one`, `a_flush_batches_for_peers_that_take_batches_under_the_per_peer_rules`, `a_received_batch_is_handled_like_its_pingwaves_one_by_one`. Not timed |
| 100 | 2026-12-21 | A search reuses a provider's catalog while the provider announces exactly what it did when the catalog was fetched, was heard from in the last 15 s, and the catalog is under 5 min old. An unchanged provider costs a search no round trip. A failed call to the provider, or a describe that disagrees with the catalog, drops it. A tool's title, version and output schema are not announced, so a change to only those shows within 5 min | `a_repeated_search_does_not_fetch_again_until_something_changes` (11 searches, 1 fetch). Counted, not timed |
| 68 | 2026-12-20 | Deliverers are kept by stream, then by (era, revision) | `the_sources_of_a_revision_are_its_own_streams_and_eras`. Not timed |
| 83 | 2026-12-21 | An unfiltered poll in the default order asks each shard for its share of the limit (each at least one), not twice that, starting from a shard that moves each poll. A shard that filled its share and has more is asked for what the others left, for up to 3 rounds. 100 events at 16 shards: 224 fetched → 100. The cut no longer always falls on the highest shards, and one busy shard fills the page instead of returning 14. Filtered, timestamp-ordered and consume-once polls are unchanged | `an_unordered_poll_fetches_its_limit`, `an_unordered_poll_reaches_every_shard`, `one_busy_shard_fills_an_unordered_page`. Counted, not timed |
| 101 | 2026-12-22 | A shard's batch worker takes everything that queued up while a dispatch was in flight into the next batch, up to `max_size`, whatever the adaptive size says. A chunk that would not fit goes first into the batch after. 26,000 queued events reach a slow adapter in 4 batches instead of 26. With nothing waiting, batches form as before | `a_slow_adapter_is_given_what_queued_up_as_one_batch` |
| 90 | 2026-12-21 | The 30 s token sweep checks a retained chain's signatures only until they first pass, through the same `RetainedChain::reverify` the publish path uses; time bounds, revocation, the channel's current roots and scope are re-checked on every pass. A pass no longer verifies one signature per link per subscription; one token verification measured 33 µs for issue 75 | `the_sweep_verifies_signatures_once_and_the_rest_every_pass`. Not timed |
| 79 | 2026-12-22 | No Python handler bridge takes the GIL on an async worker: nRPC, org, A2A, published tools and the enrollment approver. An `async def` handler's coroutine is started on a blocking thread and its result is converted in its done-callback, both in one helper (`async_bridge::run_handler_coro`); a `def` handler's callable is shared by `Arc`; a cancelled coroutine is cancelled from a blocking thread. The nRPC observer still runs in its runtime task, now under `block_in_place`. Daemon callbacks (`compute.rs`, `meshos.rs`), which the core calls synchronously, take the GIL under `block_in_place` since 2026-12-23 | `a_sync_handler_call_does_not_wait_for_the_gil_on_the_worker` and its two async siblings hold the GIL and check that the runtime's only worker still runs a task. Not timed |
| 78 | 2026-12-22 | Go nRPC and org handlers run on reused threads: an idle one, else a new one, at most 4,096 running at once. A call past that fails as it does when the OS refuses a thread. Nothing queues behind a running handler, since a handler may call back into the node and wait for another. A thread idle for 10 s ends | `calls_one_after_another_share_a_thread_until_it_idles_out`, `a_job_never_waits_behind_running_ones`, `a_panicking_handler_does_not_take_its_thread_along`, `no_job_is_lost_under_contention` |
| 81 | 2026-12-21 | Each tick forgets a daemon that stopped at least `MeshOsConfig::stopped_daemon_retention` ago (new, default 5 min), so the state, the tick scan and the snapshot follow the daemons that are live or recently stopped. Kept regardless: a daemon this node is meant to run, one still in backoff, one with no exit on record, and all of them during a maintenance window. Registering a daemon and `refresh_metadata` copy only the snapshot's peers. Not covered: explicit `Stop` intents in the desired state are still kept for ever | `a_stopped_daemon_is_forgotten_after_its_retention`, `an_unregistered_daemon_leaves_the_snapshot`. Not timed |
| 107 | 2026-12-20 | The part dedup is kept by origin. A departed origin leaves the two sets that were never pruned | `the_dedup_forgets_one_origin_and_keeps_its_bound`, `a_departed_origin_leaves_the_per_origin_sets` |
| 77 | 2026-12-22 | The MCP serve shim answers up to 64 requests at once on its one task, and writes each response when it is ready. `notifications/cancelled` drops the request it names, which cancels its mesh call, and the request is not answered. After the host closes stdin, what is in flight is still answered | `a_slow_call_does_not_hold_up_the_others`, `a_cancelled_call_stops_and_is_not_answered`, `requests_past_the_limit_wait_their_turn` |
| 89 | 2026-12-22 | A best-effort or collecting publish to 32 or more subscribers is shared among the runtime's workers, at least 16 subscribers each and at most `max_inflight` tasks (`publish_workers`). Workers make first sends only; waiting for a full window and re-checking admission stay on the caller's task. Measured, release test build, 32 threads: 256 subscribers 2.8 ms → 0.75 ms per publish. Fail-fast publishes are still sequential, and the admission pass before the sends still runs on one task | `a_large_fan_out_uses_more_than_one_thread` |
| 94 | 2026-12-22 | A floor from the control channel is still verified and enforced on the ingress task, so nothing after it is judged by the authority it revoked; its log write runs on a blocking thread (`SubnetFloorStore::commit_in_background`), and floors accepted before that write starts share it. The store no longer holds its acceptance lock across a write, so a slow disk does not stall ingress behind another caller's commit either. The API and readback paths still wait for the disk before calling a floor durable. The whole log is still rewritten per write | `a_background_commit_does_not_wait_for_the_disk`, `a_failed_background_write_is_persisted_by_a_retry`, `a_write_owed_at_shutdown_is_made`, `a_floor_from_the_channel_survives_a_restart` |
| 96 | 2026-12-21 | A blob chunk channel's heartbeats go quiet once its replicas hold it: every 20 intervals (10 s at the default 500 ms) instead of every one, through the new `ReplicationConfig::quiet_when_idle`, which chunk channels always set. A channel goes quiet only when every peer reports its tail, nothing is syncing, and every peer says it understands quiet heartbeats (heartbeat feature bit 1); its heartbeats then carry bit 7, and receivers allow it 20 times the usual silence. Any change, a write included, ends it at the next tick. ~1,000 packets/s per replicated GiB → ~50. The cost: a failed peer on a quiet chunk is noticed after ~30 s, not 1.5 s. The per-chunk tick still runs every interval | `a_settled_channel_goes_quiet_and_a_write_wakes_it` (60 heartbeats in 3 s → at most 8, no election), `a_channel_stays_loud_unless_both_sides_can_be_quiet`, `a_quiet_peer_may_be_silent_for_longer`, `quiet_cadence_steps`. Counted, not timed |
| 72 | 2026-12-20 | Reads and existence checks look for a chunk's file before opening it. With replication on, `exists` and `fetch` no longer start pulling an absent chunk; `prefetch` still does. Requests are still served without a limit on tasks | `probing_for_an_absent_chunk_creates_no_file` |
| 106 | 2026-12-22 | A keep-alive signs its refresh alone. The held parts are re-signed when the node next hands some out (a peer that lacks the era, a `Want`), once per keep-alive at most (`PartEmitter::renew_held`). A receiver moves the expiry of the origin's installed union in place (`Fold::renew`) and rebuilds it only if something else changed or the fold lost it. 8,192 entries, dev build: 46 → 0.6 ms on a receiver; on the origin 1 signature instead of 162 (about 55 ms). The org plane's origin does the same since 2026-12-23: a keep-alive signs and seals its refresh alone, and the parts are renewed and sealed again when handed out. Walking the entries to extend them is still linear | `a_refresh_renews_the_union_in_place`, `a_refresh_rebuilds_a_union_that_is_gone_or_changed`, `held_parts_are_renewed_when_handed_out_so_the_era_is_obtainable_past_the_ttl`; a debug assertion fails any hand-out of parts not renewed |
| 93 | 2026-12-21 | `find_capabilities_for_grant` reads only its grant's key range: the store is keyed `(scope, provider)` and `Grant` orders by `grant_id` first, so one grant's entries are contiguous. A DISCOVER grant's lookup in `org.call` no longer walks the whole store under the two node-wide locks | `a_grant_query_reads_exactly_its_own_range`. Not timed |
| 71 | 2026-12-20 | A chunk file on disk is closed once it is idle and more than 64 files or 64 MiB are open, and a closed chunk is read without opening it. 128 full chunks keep 64 MiB instead of 512; 2,000 small ones keep 64 files instead of 2,000. Reading a closed chunk costs 1.6 ms for 4 MiB and 0.16 ms for 8 KiB, against 0.9 and 0.004 in memory. Chunks in memory only still stay open. A replicated chunk's file stays open too, but since 2026-12-23 its payload leaves memory past the same limits and is read from disk (`replicated_chunks_do_not_stay_in_memory`) | `chunk_files_on_disk_are_closed_when_idle`, `open_chunk_files_are_bounded_in_bytes`, `chunk_files_in_memory_stay_open`, `a_chunk_file_in_use_stays_open_until_it_is_not`, `chunks_are_never_missing_while_their_files_are_closed`, `a_closed_chunk_is_checked_when_it_is_read` |
| 92 | 2026-12-21 | A full caller reply-subscription registry (1,024 pairs) evicts its least recently used entry for a new pair instead of refusing it with `NoRoute` for the life of the process. An entry only records that the caller subscribed, so evicting it unsubscribes nothing and a reply in flight still arrives; the next call to that pair subscribes again | `a_full_registry_evicts_its_least_recently_used_entry` |
| 82 | 2026-12-20 | The 64-bit filter is a field each new origin adds its bits to. The exact map still grows with every origin | `the_kept_filter_matches_one_built_from_every_origin` |
| 103 | 2026-12-20 | A stream's scheduler queue is created by its first packet, not when the stream opens | `an_idle_cleanup_keeps_the_configured_stream_weight` |
| 85 | 2026-12-20 | The router's send loop waits for a packet or a stop, and wakes once a second to drop idle queues. The grant drainer's fallback is 250 ms | `an_idle_send_loop_waits_for_a_packet_or_a_stop` |
| 88 | 2026-12-20 | Subscribe chains and subscription generations are kept by peer | `peer_failure_cleanup_evicts_only_the_failed_peers_state`. Not timed |
| 91 | 2026-12-20 | A full cache reclaims expired slots before it refuses a token. With every slot live, `insert` still returns `Ok`, now with a warning in the log: an error would be a new `TokenError` in every binding | `a_full_cache_reclaims_expired_slots_for_a_new_token` |
| 105 | 2026-12-20 | Operations are counted in the striped counter the bus already had | `shutdown_waits_for_operations_on_every_thread`. Not timed |
| 102 | 2026-12-20 | A submit judges only the entry it names. The table is walked at most every 10 s | `a_retired_id_can_be_submitted_again_before_the_table_is_walked` |
| 95 | 2026-12-20 | The nonce is checked before the signature. The sweep compares timestamps and looks up only what expired. Socket buffers are 8 MiB where the OS allows. The sweep is still inline | `a_sweep_drops_only_idle_channels`, and a count of signatures checked. Not timed |
| 109 | 2026-12-20 | On a multi-threaded runtime the worker's other tasks move to another thread before the fsync | `a_background_fsync_does_not_hold_an_async_worker` |
| 69 | 2026-12-22 | Tool watchers wait on a new fold signal that a keep-alive renewing an unchanged payload does not raise (`Fold::subscribe_content_changes`). While real changes keep coming, a watcher pauses four times its last scan, at most 1 s. A scan parses only the tool tags. Found on the way: a node's tags reached the fold in a different order on every announcement, so the fold's own "nothing changed" shortcut never applied and every keep-alive rebuilt that node's index entries; tags are now sorted | `content_changes_are_silent_on_a_refresh_with_the_same_payload`, `an_unchanged_reannouncement_is_not_a_content_change`, `the_same_set_projects_to_the_same_payload_every_time` |
| 70 | 2026-12-22 | The whole-set announcements held for replay are bounded at 64 MiB, the relay part cache's budget; past it, the origin refreshed longest ago goes first and returns with its next keep-alive. They are held encoded, so a replay encodes nothing. The replay is paced like the parts replay (1,000 at chunk speed, then 1,500/s), and its second pass leaves out origins that speak parts when the peer does too, since that pass's parts beacons cover them. The first pass is still one datagram per origin, until the breaking release that removes `0x0C00` | `the_store_stays_within_its_budget_oldest_refresh_first_out`, `the_second_replay_pass_leaves_out_what_parts_cover` |
| 108 | 2026-12-20 | An event is checked against its checksum for the window it begins in, not again for each window it spans | `a_large_event_is_checked_once`, `a_corrupt_large_event_is_refused` |
| 97 | 2026-12-20 | The cache sweeps a file it opened once the file is an eighth past the per-channel limit. A file it shares with the application is left to the application's retention | `a_channel_is_held_to_its_own_cap`, `a_shared_file_is_not_trimmed` |
| 110 | 2026-12-20 | The fold yields every 64 events of a backlog. The backlog is still read at once, so that a sweep cannot take the rest of it | `catch_up_lets_other_tasks_run` |
| 112 | 2026-12-20 | Retry records last an hour. Reassemblers with no chunk for 5 minutes go when another migration starts, which is also the sweep missing in 66 | `completed_records_expire`, `a_stale_reassembler_is_dropped_and_a_live_one_kept` |
| 80 | 2026-12-20 | The default ring is 65,536 slots per shard and the queue behind it 32 batches. A producer that relied on the old default for longer bursts sets `ring_buffer_capacity` | `a_stalled_adapter_pushes_back_at_the_default_sizes` |
| 98 | 2026-12-20 | A session's maps have 16 shards. On a 32-thread host with no streams open: 7.6 → 0.95 µs per peer and tick | Timed in a release build, 100,000 ticks |
| 52 | 2026-12-20 | The router sends scheduled packets through the node's own socket, relayed ones included, and counts those the OS refuses. A 4 MiB chunk between two nodes on the machine's LAN address: 6.46 → 0.050 s | `scheduled_packets_leave_from_the_nodes_socket`, `a_node_sends_scheduled_packets_from_its_own_address` |
| 55 | 2026-12-20 | `MeshBuilder::protected_call_limits` sets the active-call limits. A call refused for capacity is no longer charged to the failed-admission budget. The default per caller is 256, from 64; 4,096 per node and 512 per organization are unchanged. A refusal for replay capacity is still charged, since it follows the signature checks | `calls_over_the_active_limit_do_not_throttle_the_caller`, `impossible_active_call_limits_are_refused` |
| 53 | 2026-12-20 | A resent packet's backed-off timeout stays in force for new packets until one that was not resent gives a round-trip sample, and a new stream starts from what the session's streams have learned. A 1 MiB chunk through a delaying proxy: at 100 ms 406 → 595 KiB/s and 2.0 → 1.1 sends per frame; at 200 ms 159 → 299 KiB/s and 3.1 → 1.1. What limits it now is the 64 KiB window (59) | `a_slow_path_is_learned_after_a_few_spurious_resends`, `a_new_stream_starts_from_the_rto_of_its_path`, `a_streams_learned_rto_reaches_the_sessions_other_streams` |
| 54, oversized snapshots | 2026-12-20 | A snapshot over 64 MiB, which no target accepts, fails the migration at its source with `SnapshotTooLarge`, before anything is sent. The chunks themselves: next row | `a_snapshot_too_large_to_migrate_fails_at_once`, `a_snapshot_no_target_would_accept_is_not_sent` |
| 54 | 2026-12-20 | Migration messages go on a reliable stream to peers that announce it, and are handled off the ingress task. A migration that nobody answers ends with an error. 10 MiB at 1% loss: never → 0.15 s. 60 MiB over loopback without loss: never → 0.54 s. [Plan and results](../plans/MIGRATION_RELIABLE_TRANSPORT_PLAN.md) | `a_large_snapshot_survives_one_percent_loss`, `a_migration_driven_by_a_third_node_survives_heavy_loss`, `a_migration_that_loses_a_message_still_ends`, `wait_returns_when_the_target_stops_answering` |
| 57, the window | 2026-12-20 | A reply that meets a full reply window waits for it, up to 30 s, without holding up other callers; the final messages of streaming calls do too. Before, 56 of 64 full-packet replies that finished together were lost. Replies over one packet are still limited to 8 at a time per node, and the ninth caller is told so | `replies_that_finish_together_all_arrive`, `a_full_reply_window_holds_up_only_its_own_caller`, `waiting_responses_take_turns_and_are_bounded` |
| 60 | 2026-12-20 | A transfer gets a window of up to 256 KB on both ends, its share of the receiving socket's buffer; the request states it. A 1 MiB chunk over a 30 ms round trip: 530 → 157 ms. The window alone made concurrent transfers on a fast link slower, for two reasons also fixed: a node's receive buffer was the 256 KB meant for tests (now 4 MiB), and a receiver that closed its stream on the last packet never acknowledged it, so every chunk's last window was sent again. 64 chunks of 4 MiB over loopback, 8 and 64 at once: about 870 → 1,090 and 420 → 960 MiB/s on Windows | `a_chunk_fetch_fills_its_window_on_a_slow_link`, `transfers_share_the_receive_buffer`, `the_holder_is_done_when_the_requester_is`, `a_grant_for_a_closed_stream_keeps_its_ack` |
| 86 (Rust) | 2026-12-21 | The Rust SDK's `EventStream` ends an idle backoff as soon as events arrive: `EventBus::arrival_mark` / `arrived_since` combine a signal the batch workers raise per dispatched batch with the adapter's own (`Adapter::arrivals`), which the mesh adapters (`MeshNode`, `NetAdapter`) raise per received event or packet. Redis and JetStream report no arrivals, so a subscriber there keeps its backoff for other writers' events. The TS and Python SDKs still poll on their own backoff | `a_dispatched_batch_ends_an_idle_backoff`, `an_adapters_own_arrival_ends_an_idle_backoff` (both fail with the wake removed), `a_wait_ends_on_the_next_signal_and_not_before` |
| 86 (TS, Python) | 2026-12-21 | The TS and Python SDKs' `EventStream` waits for arrivals instead of sleeping its idle backoff, through new binding calls: Node `arrivalMark()` / `waitForArrivals(mark, timeoutMs)`, Python `arrival_mark()` / `wait_for_arrivals(mark, timeout)` (GIL released). The mark crosses the boundary as `ArrivalMark::to_token`. A binding without the calls falls back to the sleep | `stream_arrivals.test.ts` (native and fake bus), `test_net_wait_for_arrivals.py`, `test_stream_arrivals.py`, `an_arrival_mark_round_trips_through_its_token` |
| 64 | 2026-12-21 | A routed handshake packet is paced before any Noise work, by the same budgets as `accept()` (5 a second per initiator, a shared reserve of 32, 256 a second in all), keyed by the initiator's routing id because every routed packet comes from its relay; `MeshNode::routed_handshakes_paced` counts the drops. What passes is answered on a task of its own, not the receive task. The direct path needed nothing: after `start()` it only forwards to initiators already waiting | `routed_handshakes_are_paced_and_answered_off_the_receive_task` |
| 76 | 2026-12-21 | An `org.call` checks only the validity windows of the caller's own membership, dispatcher grant and capability grants, through the new `window_is_current_at_with_skew` on each type. `OrgCredentials::new` verified their signatures, and a bound client's credentials never change. Each signature check it no longer repeats cost 32.9 µs (release, Windows): two per call, plus one per held grant per cross-org candidate. The provider still verifies everything it is sent | `the_window_check_agrees_with_the_full_check_on_verified_credentials`, and the existing `an_expired_membership_refuses_at_call_time` |
| 62 | 2026-12-21 | The application's inbound queues hold at most `MeshNodeConfig::inbound_queue_bytes` (default 64 MiB; `MeshBuilder::inbound_queue_bytes` in the SDK). Past it a reliable packet bound for them is not accepted, so its sender keeps and resends it, and a fire-and-forget event is dropped; `MeshNode::inbound_refused` counts both. Traffic for an nRPC dispatcher, a blob transfer or a stream sink is not limited by it | `a_full_inbound_queue_holds_reliable_events_back_until_read`, `a_full_inbound_queue_drops_fire_and_forget_events` |
| 75 | 2026-12-21 | The token cache decides each cached token's signature once: at `insert`, which verified it, or at the first lookup that reaches a token stored by `insert_unchecked`. Every lookup still checks the window, revocation, subject and scope. A cached PUBLISH grant's lookup: 33.3 µs → 215 ns (release, Windows); the publish gate already remembered a verified chain | `a_cached_tokens_signature_is_decided_once_and_its_window_every_time` |
| 73 | 2026-12-20 | Towards a peer that announces `net.meshdb.stream@1`, MeshDB frames ride a reliable stream, and a server sends no more result batches than the caller has room for: the caller grants credit as it reads (`MeshDbRequest::Grant`), and a server waits up to 60 s for it. 20,000 rows to a slow reader over a link losing 1 packet in 50 arrive whole. Towards an older peer frames are datagrams as before | `a_slow_reader_gets_a_large_result_whole`, `a_large_result_crosses_a_lossy_link_to_a_slow_reader` |
| 74 | 2026-12-20 | A streaming call that sets no response window gets 64 chunks (`DEFAULT_STREAM_WINDOW_CHUNKS`): the server waits for a caller that does not read, instead of the caller buffering all of it. `Some(u32::MAX)` is as good as no limit, and a server from before flow control ignores the window | `an_unread_stream_holds_at_most_the_default_window` |
| 65 | 2026-12-21 | A peer transition names the node it changes, and the session projection recomputes only the providers that node was and is pinned to. The rows are split into 256 pieces by a keyed hash of the provider, so publishing copies one piece. With 10,000 pinned peers a transition took 2.2 ms and now takes 1.8 µs (release, Windows). Debug builds compare every update with a full rebuild and panic on a mismatch. The one peer removal that bypassed a transition, the WebRTC budget breach, now goes through one | `a_transition_copies_only_the_piece_its_provider_lives_in`, `removing_one_of_two_sessions_for_a_provider_restores_the_other`, `a_peer_changed_outside_a_transition_is_caught_in_debug_builds` |
| 59 | 2026-12-20 | A session learns its round trip from its first exchange, its reliable streams share one congestion window, and a stream with the default window doubles it up to 1 MiB while it is the limit, towards a peer that makes room (`net.reliable.reorder_pool@1`). One stream at 100 ms: 0.6 → 7.0 MB/s; 8 parallel streams or blob chunks on 1–3 MB/s links no longer fail. `docs/internal/plans/STREAM_WINDOW_AND_CONGESTION_PLAN.md` has the measurements | `short_streams_teach_a_slow_path`, `streams_share_the_window_and_none_starves`, `a_timed_out_flight_is_resent_as_the_window_allows`, `a_default_window_grows_while_it_holds_the_stream_back`, `holds_beyond_the_window_share_a_pool`, `a_chunk_fetch_outgrows_the_default_window_on_a_slow_link`, `calls_wait_for_room_in_the_request_window` |
| 58 | 2026-12-20 | A reliable publish waits up to 5 s for a subscriber whose window is full; `PublishConfig::max_wait` changes that, also in the bindings. A subscriber that takes nothing costs one wait, not one per publish, and the wait holds up nobody else's copy. The window itself is still 64 KiB per round trip (issue 59) | `a_reliable_publish_waits_for_the_window`, `a_stalled_subscriber_is_waited_for_once`, `a_subscriber_that_left_meanwhile_gets_nothing`, `only_a_publish_that_wants_to_waits` |

Two issues marked Easy were left alone:

- **104:** turning dynamic scaling off by default would make `manual_scale_up`
  and `manual_scale_down` fail on a default bus, to save a few nanoseconds per
  event.
- **113:** the copies cost under 1 µs per packet, and removing them changes who
  owns a buffer across the C ABI.

## How this was done

Nine read-only passes, one per area: the event bus; the mesh data plane; the
mesh control plane; the wire crate and WebRTC; capabilities; organizations,
identity and subnets; storage and RPC; compute, MeshOS and daemons; SDKs,
bindings, payments and MCP. Each pass had to name a production call chain, the
quantity that grows, and any cap on it, because earlier static audits reported
test-only code and capped structures as hot paths.

I then re-read the cited code for every Critical and High finding and for most
of the rest. Rows marked † were read by one pass only. Four things were run;
see [Measurements](#measurements).

## How to read the tables

Severity and difficulty mean what they mean in the ranked plan.

| Severity | Meaning |
|---|---|
| Critical | A hard ceiling or an outright failure at ordinary load |
| High | Limits throughput, stalls unrelated traffic, or grows without bound |
| Medium | A clear cost at scale or in one feature |
| Low | Real but small; fix it when already working in that code |

| Difficulty | Meaning |
|---|---|
| Easy | Contained change, no contract or ordering question |
| Medium | Touches concurrency, caching or a security check; needs new tests |
| Hard | Changes a wire format, a storage format or a core structure |

| Evidence | Meaning |
|---|---|
| **Measured** | Run for this document; see [Measurements](#measurements) |
| **Read** | The mechanism is in the code at the cited lines; the cost follows from constants there |
| **Estimate** | The mechanism is in the code; the cost uses an assumed per-item time or behaviour that was not traced. Measure before relying on it |

"Ingress task" means the single task that receives and dispatches every packet
(plan issue 12). Work done there delays every peer.

## Critical

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 52 | Blob-transfer data leaves from a socket bound to 127.0.0.1, so between hosts every first transmission is lost | Medium | 617 KiB/s → the rate of the link (71,400 KiB/s over loopback on the same machine) | Measured |
| 53 | A reliable stream never learns the round-trip time on a path slower than ~75 ms | Medium | At 100 ms: 2 sends per frame → 1, 326 → up to 640 KiB/s. At 200 ms: 3 → 1, 146 → up to 320 KiB/s | Measured; targets are arithmetic |
| 54 | A daemon migration sends its snapshot as unacknowledged datagrams, and a snapshot over 64 MiB never arrives | Medium | 10 MiB at 0.1% loss: 22% → ~100% success. Over 64 MiB: 0 → works | Read |
| 55 | A caller with more than 64 protected calls in flight is cut to roughly 64–72 calls/s, and the limit cannot be configured | Medium | Limit set by configuration; refusals for capacity no longer throttle the caller | Read; the collapse is an estimate |
| 56 | An in-memory Redex file with retention stops accepting appends after 4 GiB of lifetime payload | Easy | 0 → works | Measured |

### 52. Transfer data is sent from a loopback-bound socket

- **Where:** `net/mesh.rs:16065` (the router is bound to `127.0.0.1:0`),
  `net/router.rs:763`, `:1148` and `:1259–1265` (send, result discarded),
  `net/mesh.rs:57234` (`deliver_stream_packet`),
  `net/dataforts/blob/transfer.rs:704` (`with_scheduled(true)`).
- **Why:** a scheduled stream hands its packets to the router's fair scheduler.
  The router's send loop writes them on its own socket, not on the node's. A
  socket bound to loopback cannot send to another host: Windows returns error
  10051 and Linux returns `EINVAL`. The result is dropped (`let _ = …`), and
  the enqueue had already returned `Ok`, so the stream counts the packet as
  sent. Only the retransmit loop, which uses the node's own socket, delivers it.
- **Who is affected:** `serve_chunk` is the only scheduled stream in the tree.
  That is every blob and directory transfer (`net-mesh transfer`, the SDK's
  `serve_blob_transfer`, the Node and Python bindings) between two hosts, and
  any transfer to an IPv6 peer. `dataforts` is a default feature.
- **Measured:** two nodes on one machine, bound to its LAN address instead of
  loopback. A 4 MiB chunk took 6.64 s (617 KiB/s) against 0.057 s on loopback.
  On a real link the 30 s `TRANSFER_TIMEOUT` is close: 4 MiB needs 137 KiB/s.
- **Why nobody saw it:** every test and benchmark binds `127.0.0.1`, where the
  router's socket works.
- **Side effect on loopback:** the receiver sees data from a port that is not
  the peer's, which reaches the peer-moved path (`net/mesh.rs:33877`). †
- **Fix:** send what the scheduler picks through the node's `PeerSink`, and
  count send errors instead of discarding them.

### 53. The retransmit timeout never adapts above ~75 ms

- **Where:** `wire/src/reliability.rs:756` (`DEFAULT_RTO` = 50 ms), `:935`
  (per-packet backoff), `:1501` (the timeout test), `:1596` (a sample is taken
  only when `retries == 0`), `:965` (a timeout sets the congestion window to
  `MIN_CWND` = 2); `net/mesh.rs:117` (`RETRANSMIT_TICK` = 25 ms). `set_rto` has
  no caller.
- **Why:** a packet is resent 50–75 ms after it was sent. If its ack takes
  longer, it has been resent before the ack arrives, so it gives no round-trip
  sample. The backoff belongs to the packet, not the stream, so the next new
  packet starts at 50 ms again. The stream therefore never leaves 50 ms.
- **Measured:** a 1 MiB chunk through a UDP proxy that delays both directions.

  | Nominal round trip | Rate | Data frames sent per frame needed |
  |---|---|---|
  | 0 ms | 2,046 KiB/s | 0.99 |
  | 30 ms | 1,479 KiB/s | 0.99 |
  | 50 ms | 948 KiB/s | 1.11 |
  | 70 ms | 437 KiB/s | 1.97 |
  | 100 ms | 326 KiB/s | 1.97 |
  | 200 ms | 146 KiB/s | 2.95 |

  The proxy ran on Windows, whose timers add 15–30 ms to each nominal figure.
- **Also known in one place:** `leaf/src/wasm.rs:2176–2188` records the same
  failure at a measured 62 ms round trip. It was fixed there by acking sooner,
  not in the sender.
- **Who is affected:** every reliable stream across continents, through relays,
  or to a browser on a mobile link. Streams gated on the congestion window
  (SDK and binding streams, blob transfer) also stay at 2–3 packets in flight.
- **Fix:** seed the timeout from a session-level round trip (the handshake or a
  heartbeat), and keep the backed-off timeout for new packets until a packet
  that was never resent yields a sample.

### 54. Migration snapshots are sent unreliably

- **Where:** `net/compute/orchestrator.rs:779` (`MAX_SNAPSHOT_CHUNK_SIZE` =
  7,000), `:808` (`MAX_PENDING_REASSEMBLY_BYTES` = 64 MiB), `:834`
  (`chunk_snapshot`); `net/mesh.rs:35484–35504` (one `tokio::spawn` per chunk,
  `PacketFlags::NONE`), `:51742` (`send_subprotocol`);
  `sdk/src/compute.rs:2236` (`wait` has no timeout);
  `net/subprotocol/migration_handler.rs:1159–1177`.
- **Why:** each 7,000-byte chunk is one best-effort datagram. Nothing
  retransmits it and nothing asks for a missing chunk. The source accepts
  snapshots up to ~4 GiB, but the target's reassembler refuses bytes past
  64 MiB; that error is logged on the target and no `MigrationFailed` goes
  back. `MigrationHandle::wait` then waits for ever. Events buffered at cutover
  are sent the same way.
- **Cost:** success is (1 − loss)^chunks.

  | Snapshot | Chunks | Success at 0.1% loss | Success at 1% loss |
  |---|---|---|---|
  | 1 MiB | 150 | 86% | 22% |
  | 10 MiB | 1,498 | 22% | ~0 |
  | 64 MiB | 9,587 | ~0 | ~0 |

- **Not checked:** whether the unpaced burst overruns socket buffers on a clean
  link.
- **Fix:** send the snapshot and the cutover events over a reliable stream or
  the blob transfer engine, and answer a reassembly refusal with
  `MigrationFailed`.

### 55. Protected calls: 64 in flight per caller, not configurable

- **Where:** `net/cortex/rpc.rs:4183` (`CallLimits::q1_defaults`: 4,096 per
  node, 64 per caller, 512 per organization), `:5960` (the registry is always
  built from the defaults; the only setter is behind `test` or `fixtures`);
  `net/behavior/org_admission_replay.rs:490–493` (failure limiter).
- **Why:** a unary call holds a slot until its handler returns, so a caller is
  bounded at 64 ÷ handler time. A refusal for capacity is then charged to the
  failed-admission limiter as a forged proof would be (64 burst, 8 per second).
  With no tokens left, every opening from that peer is refused, including ones
  that would have found a free slot.
- **Cost:** the cap alone gives 640 calls/s at a 100 ms handler. Past it, the
  limiter drains within a second and admission settles near 64–72 calls/s
  whatever the handler time: at 20 ms that is 3,200/s of capacity reduced
  about 45 times. The steady state was derived from the control flow, not run.
- **Related:** plan issue 3 raised the replay caps for the same callers. This
  limit sits behind it and was not raised.
- **Fix:** expose `CallLimits` on `MeshNodeConfig` and `MeshBuilder`, and do not
  charge capacity refusals to the failure limiter.

### 56. In-memory Redex files have a 4 GiB lifetime

- **Where:** `net/redex/file.rs:644–648` (`offset_to_u32`), `:1705–1736` (the
  retention sweep rebases offsets only `if self.inner.disk.is_some()`).
- **Why:** an entry's offset is a `u32` over the bytes ever appended. The sweep
  resets that base for a disk-backed file only. The default file is in memory
  (`persistent: false`), so its base only grows. The comment above
  `offset_to_u32` says the reverse.
- **Measured:** 1 MiB appends with a 16 MiB retention limit, swept every 8
  appends. Append 4,096 failed with `SegmentOffsetOverflow` at exactly
  4.00 GiB, with 15 events live. Another sweep did not help.
- **Cost:** 68 minutes at 1 MB/s; 12 hours at 100 KB/s; 5 days at 10 KB/s.
- **Fix:** rebase in-memory files in the sweep as disk-backed ones are.

## High

### Streams and RPC

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 57 | A unary reply that meets a full reply window is dropped; replies over one packet are limited to 8 at a time per node | Medium | Removes reply loss: 16 calls with 8 KB replies finishing together lose about 8 today | Read |
| 58 | A channel publish fails at once when the subscriber's 64 KiB window is full, even in reliable mode | Medium | Publish waits for credit. Today's ceiling before errors is 160 events/s of 8 KB per subscriber at 50 ms | Read |
| 59 | Every stream is capped at one fixed 64 KiB window per round trip | Medium, Hard if the receiver must learn the sender's window | 640 KiB/s per stream at 100 ms → scales with the window | Read |
| 60 | Blob transfer asks for a 256,000-byte window and never gets it | Medium | 8 → 31 packets in flight per chunk stream (~4×) | Read |
| 73 | A federated MeshDB result over ~4,096 rows fails unless the consumer keeps up, and a lost datagram silently removes up to 64 rows | Hard | Large results: fail → work; silent row loss removed | Read |
| 74 | A server-streaming call buffers without bound on the client by default | Medium | Bounds client memory to the window | Read |

- **57:** `net/mesh_rpc.rs:6148–6171` (the drainer logs the failure and drops
  the reply), `LARGE_RESPONSE_PUMP_SLOTS = 8`. The caller waits out its
  deadline. Streamed chunks already wait for credit
  (`publish_stream_chunk_to_caller`); unary replies do not.
- **58:** `net/mesh.rs:51166` (the publish stream always uses
  `DEFAULT_STREAM_WINDOW_BYTES`), `:51222`. Only fragmented events wait. The
  rest appear in `PublishReport.errors`. `PublishConfig` has no window setting.
- **59:** `wire/src/stream.rs:82`. Credit returns when a packet is received,
  not when the application reads it, so the window only caps bytes in flight
  and never grows. The receiver sizes its reorder hold from its own default, so
  raising only the sender's window makes the receiver drop what lies past
  64 KiB behind a lost packet (`net/mesh.rs:37280`). The probe for issue 53
  agrees: 2,046 KiB/s at a real round trip near 31 ms is 64 KiB per round trip.
- **60:** the fetch request arrives on the transfer stream id, and inbound
  accounting creates that stream with the default window before `serve_chunk`
  opens it. `open_stream_full` is first-open-wins (`wire/src/session.rs:2031`)
  and logs "ignoring conflicting config". Fix both ends together, or issue 59's
  hold mismatch applies.
- **73:** `net/behavior/meshdb/transport.rs:86` and `:99` (64 frames of 64
  rows), `:656`. Batches are unreliable datagrams with no sequence number and
  no flow control. Needs `enable_meshdb_on_mesh`.
- **74:** `net/cortex/rpc.rs:9507` (`unbounded_channel`);
  `CallOptions::stream_window_initial` defaults to `None`
  (`net/mesh_rpc.rs:228`) and no SDK sets it.

### The ingress task and the control plane

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 61 | Every pingwave is re-sent to every other peer, inline on the ingress task | Medium | 200,000 sends/s at 1,000 direct peers → one batched datagram per peer per tick | Estimate |
| 62 | The inbound event queue has no limit and gives no back-pressure | Medium | Stops growth of ~3.6 GB an hour per 1 MB/s that nobody reads | Read |
| 63 | A peer can create stream state with any packet; the 4,096 cap is applied every 5 s by a quadratic pass | Easy | 25–50 s heartbeat stall at 100,000 streams → milliseconds | Estimate |
| 64 | Inbound handshakes do Noise and Ed25519 on the ingress task, with no pacing | Medium | Removes ~150–200 µs of ingress per handshake, and 40–60 µs per forged one | Estimate |
| 65 | Each peer install, identity pin or failure rebuilds the whole session table | Medium | ~2.5 ms per transition at 10,000 peers, ~25–30 s to form the mesh → constant per peer | Estimate |
| 66 | A migration snapshot is captured, chunked and restored on the ingress task, and partial snapshots are never swept | Medium | Removes a ~40 ms stall per 64 MiB of state, and up to 64 MiB pinned per abandoned migration | Estimate |

- **61:** `net/mesh.rs:33476–33515`. Each node originates one pingwave per 5 s
  with a hop limit of 3 (`net/behavior/proximity.rs:524`). A node forwards each
  novel one to all its peers with one `try_send` each. For a hub or a full mesh
  of P peers that is P² sends per 5 s. A hub saturates the ingress task near
  1,600–2,000 direct peers at an assumed 1.2–3 µs per send.
- **62:** `net/mesh.rs:1096` (`SegQueue`), push at `:37121`, the only pop at
  `:60046`. The comment at `:37162` names "the shard queue depth" as the
  backstop; no such limit exists. A node that never calls `recv` (an RPC-only
  service) keeps everything a peer sends. Two passes found this independently.
- **63:** creation at `wire/src/session.rs:865`; eviction at `:2480`, which
  rescans every stream for each one it removes, on the heartbeat task and
  before the failure detector runs. Enforce the cap at creation and evict the
  oldest in one pass.
- **64:** `net/mesh.rs:34152` (`handle_routed_handshake`). The only
  `HandshakePacer` call is in `accept()` (`:58997`). Not confirmed: that a
  started node has no other inbound handshake path.
- **65:** `net/mesh.rs:12825` (`commit_peer_transition`), `:12152`
  (`build_session_rows`). A failure of many peers in one tick repeats it per
  peer inside the heartbeat loop.
- **66:** `net/mesh.rs:35417` says "Handler work is synchronous and cheap"; for
  a snapshot it runs the user's `snapshot()` and three copies of the state. The
  reassembler map (`net/subprotocol/migration_handler.rs:1160`) gets an entry
  before any check, and its 5-minute sweep runs only when that same entry is
  fed again. †

### Capabilities

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 67 | Parts housekeeping still walks every origin on every pass, and every keep-alive triggers a pass | Medium | ~11% of a core at 5,000 origins, ~35% at 10,000 → proportional to work due | Estimate |
| 68 | Finding who delivered a revision scans the whole deliverer map, once per revision | Easy | ~45 ms per attaching session at 3,000 origins, ~0.5 s at 10,000 → under 1 ms | Estimate |
| 69 | `watch_tools` rescans the whole fold on every fold change, once per watcher | Medium | 2.3% of a core per watcher at 1,000 origins, a full core at ~6,500 → proportional to changes | Estimate |
| 70 | The older whole-set announcement store has no size limit and replays everything, unpaced, to each new session | Medium | Bounds memory; removes 2 × origins datagrams per attaching session | Read |

- **67:** `net/capability_parts.rs:1714` (`housekeeping`), `:2173` (`plan`
  collects and sorts every stream), `:2077` (`prune`). Plan issue 14 moved only
  the whole-second expiries. The loop also runs on every `wake`
  (`:2764`), and `ingest` wakes it for every part that changes the store,
  refreshes included (`:2468`). All of it holds the lock the ingress task takes
  for each inbound part.
- **68:** `net/capability_parts.rs:2127` and `:2251`. `deliverers` is keyed
  (stream, era, revision) and both sites filter the whole map. Index it by
  stream.
- **69:** `net/mesh.rs:39861`. There is no debounce, and each keep-alive from
  each origin is a change. The scan holds the fold's read lock, so applies
  wait. `tool` is a default feature of the SDK and bindings, and `serve_tool`
  installs `tool.watch`.
- **70:** `net/mesh.rs:48156` (`relay_announcements`), `:48523` (replay).
  Retention is the announcement's own signed lifetime. 500 sessions
  reconnecting to a hub that holds 10,000 origins is 10 million datagrams.

### Storage

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 71 | Every blob chunk is a Redex file that is never closed | Medium | Memory equal to all chunk bytes touched since start → bounded; six file handles per chunk → bounded | Read |
| 72 | Asking a holder for a chunk it does not have creates a permanent chunk file there | Easy | Removes a file, three fsyncs and six handles per unknown hash | Read |

- **71:** `net/dataforts/blob/mesh.rs:2634`; `net/redex/manager.rs:194`. A
  Redex file keeps its whole payload in memory. The adapter's 64-entry handle
  cache drops only its own reference, and nothing in the blob adapter calls
  `close_file`. Storing 20 GiB holds about 20 GiB. With a 1,024 handle limit
  the store stops near 170 chunks. `docs/cli/TRANSFER.md` §7 says peak memory
  is about one chunk.
- **72:** `net/dataforts/blob/transfer.rs:504–520`, `net/dataforts/blob/mesh.rs:2922`
  and `:4179`. Serving and `chunk_exists` probe by opening the file, and
  opening creates it. Any connected peer can ask for arbitrary hashes, and
  `on_request` spawns without a limit. With replication on, the open also
  starts a replication runtime for the hash.

### Authorization

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 75 | Token-gated publish still verifies a signature per publish when the grant is in the token cache | Medium | 24.6 µs → ~0.3 µs per publish, per cached token | Read; the times are the ranked plan's |
| 76 | Every `org.call` re-verifies the caller's own credentials: two signatures plus one per cross-org candidate | Medium | 49 µs per call in one organization; 541 µs with 20 candidate providers → ~0 | Read |

- **75:** `net/mesh.rs:50523`; `net/identity/token.rs:1575–1598`. The filter in
  `candidates_for_action` calls `is_valid_with_skew`, which verifies the
  signature first (`:385`), for every token in the slot, before it tests scope.
  `TokenCache::insert` already verified it. See
  [Effect on the ranked plan](#effect-on-the-ranked-plan).
- **76:** `sdk/src/org/client.rs:1148–1161`, `sdk/src/org/call.rs:2004–2016`.
  The credential-cache plan covers the provider's side only. Verify each held
  credential once and check only its time bounds per call.

### Bindings and the MCP shim

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 77 | The MCP serve shim handles one request at a time | Medium | N parallel tool calls: N × d → d; one hung tool no longer blocks the rest for up to 120 s | Read |
| 78 | A Go nRPC handler gets a new OS thread for every inbound call, without limit | Medium | Removes ~25–60 µs per call and bounds the thread count | Estimate |
| 79 | Python handlers take the GIL on the node's own tokio workers | Medium | Removes worker stalls of ~5 ms each while the GIL is contended | Estimate |

- **77:** `adapters/mcp/src/serve/shim.rs:187–196` awaits `handle_line` inside
  the read loop. Cancellation notices cannot be read during a call either.
- **78:** `bindings/go/rpc-ffi/src/handles.rs:255–273`. The comment explains
  why the blocking pool cannot be used; a bounded pool of plain threads keeps
  that property.
- **79:** `bindings/python/src/mesh_rpc.rs:622`. `Python::attach` runs on the
  async worker before `spawn_blocking`. Those workers also run ingress,
  heartbeats and retransmits.

### Bus and compute

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 80 | Default queue sizes: 48 MiB of ring per shard, and back-pressure only after ~2 million queued events per shard | Easy | 768 MiB → ~48 MiB resident on 16 cores; backlog before the first drop 2 million → tens of thousands of events per shard | Read |
| 81 | MeshOS never forgets a daemon, so every 500 ms tick scans all daemons ever seen | Medium | Stops the growth; ~35 ms per tick at 100,000 accumulated daemons → proportional to live ones | Estimate |
| 82 | A daemon's observed horizon grows for ever and is re-hashed in full on every event that produces output | Easy | ~50 µs per event at 10,000 origins → ~0 | Estimate |

- **80:** `src/config.rs:67–68` (`ring_buffer_capacity: 1 << 20`),
  `src/bus.rs:457` (a channel of 1,024 batches of 1,000). A slot is 48 bytes
  and the ring touches every slot after a million pushes. Back-pressure counts
  events, not bytes: at 1 KiB events the backlog is ~36 GiB on 16 cores.
- **81:** `net/behavior/meshos/state.rs:392`; the only removal is the
  placeholder merge at `:386`. Unregistering sets `Stopped`. Each registration
  also deep-clones the whole snapshot to read its peers. †
- **82:** `net/state/horizon.rs:62` (`observe` never removes), `:206`
  (`encode` hashes every entry), called from `net/compute/host.rs:253`. The
  result is a 64-bit filter that only gains bits, so it can be kept as a field.

## Medium

| # | Issue and place | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 83 | A poll fetches 2–3× its limit across all shards, discards the excess and fetches it again (`src/consumer/merge.rs:665`) | Medium | 240 events fetched for 100 returned at 16 shards → ~100 | Read |
| 84 | Each shard's drain task polls on a "100 µs" sleep that really takes 1.2 ms on Linux and 15 ms on Windows (`src/bus.rs:2946`) | Medium | ~830 idle wakeups/s per shard on Linux → 0; first event after idle 1.2 ms sooner (15 ms on Windows) | Measured (the timer) |
| 85 | Two more unconditional 1 ms timers on every node (`net/mesh.rs:110`, `net/router.rs:1309`) | Easy | ~950 idle wakeups/s per node on Linux → 0 | Measured (the timer) |
| 86 | Every SDK subscribe is a sleep poll that backs off to 100 ms (`sdk/src/stream.rs:33`, `sdk-ts/src/stream.ts:15`, `sdk-py/src/net_sdk/stream.py:22`) | Medium | Up to 100 ms less on the first event after idle | Read |
| 87 | The RTC driver waits up to 5 ms with outbound packets queued (`net/rtc/driver.rs:1616`) | Medium | Up to 5 ms less per native → browser packet on a quiet session | Read |
| 88 | A peer failure scans every subscription on the node (`net/mesh.rs:16753`, `:5744`) | Easy | ~6 s → milliseconds when 10,000 peers with 10 channels each fail | Estimate |
| 89 | Publish fan-out runs on the caller's task; `max_inflight` adds no parallelism (`net/mesh.rs:50979`) | Medium | 100–200 publishes/s at 1,000 subscribers on one core → scales with cores | Estimate |
| 90 | The token sweep re-verifies every retained chain every 30 s in one pass (`net/mesh.rs:6160`) | Medium | A 246 ms block per sweep at 10,000 subscriptions → none | Read |
| 91 | `TokenCache` is never evicted and silently drops inserts at 65,536 slots (`net/identity/token.rs:1097`) | Easy | `install_token` stops being a silent no-op once the cache is full | Read |
| 92 | Caller reply subscriptions stop at 1,024 (target, service) pairs with no eviction (`net/mesh_rpc.rs:10015`) | Medium | `NoRoute` for every new pair past the cap → idle entries evicted | Read |
| 93 | Each `org.call` scans the whole scoped store per DISCOVER grant under two node-wide locks (`net/mesh.rs:27552`, `net/behavior/org_scoped_store.rs:1552`) † | Medium | 0.25–0.5 ms per grant per call at a full store → microseconds | Estimate |
| 94 | Subnet control facts are verified and persisted on the ingress task (`net/mesh.rs:36736`, `net/subnet/floor_store.rs:214`) † | Medium | Removes 2–4 ms of ingress per accepted floor, and a log rewrite that grows with every floor | Estimate |
| 95 | Blind relay: default socket buffers, a full sweep inline every 5 s, a signature check before the nonce check (`net/traversal/blind_relay.rs:955`, `:850`, `:641`) | Easy | Removes a loss burst every 5 s near the caps; a stale `REGISTER` costs no verify | Estimate |
| 96 | A replicated blob sends heartbeats per chunk for ever (`net/redex/replication_step.rs:205`) | Medium | ~1,000 packets/s each way per GiB at factor 3 → ~0 once replicated | Read |
| 97 | The greedy cache's per-channel limit is never applied (`net/dataforts/greedy/runtime.rs:951`) | Easy | A channel holds up to 3 GB instead of 100 MiB | Read |
| 98 | The retransmit tick costs per peer × map shard, not per stream (`wire/src/session.rs:318`) | Easy | ~19 µs per peer per 25 ms tick on 32 threads, ~77% of a core at 1,000 peers → small | Estimate |
| 99 | TS and Python typed channels parse every bus event once per subscriber (`sdk-ts/src/channel.ts:174`, `src/consumer/merge.rs:572`) † | Medium | Subscribers × events parses → one per event | Estimate |
| 100 | MCP search fetches every provider's full catalog on every call (`adapters/mcp/src/serve/mesh_gateway.rs:636`) | Medium | One round trip per provider per search → cached by schema hash | Read |
| 101 | The adaptive batch size follows the worker's own drain rate (`src/shard/batch.rs:172`) | Medium | Batches stay at 1,000 when a sink takes over 5 ms per batch; up to 5–8× on a slow Redis | Estimate |
| 102 | `TaskRegistry::reserve` scans the whole table on every A2A submit (`sdk/src/a2a.rs:1268`) | Easy | 4–7 ms per submit at 100 tasks/s → microseconds | Estimate |
| 103 | `open_stream` allocates a 1,024-slot scheduler queue for every stream, scheduled or not (`net/router.rs:393`) † | Easy | ~115 KiB of churn per stream opened | Estimate |

Notes on these:

- **83:** on JetStream each shard also costs one `info` call, so a poll for 100
  events at 16 shards is 256 round trips where plan issue 10 counts 101. The
  cut always falls on the high shards, which starve during catch-up.
- **84–85:** tokio rounds a sleep up to its 1 ms tick; Windows timers are
  coarser. The comment at `src/bus.rs:2939` assumes 100 µs. Both loops in 85
  already wait on a `Notify`.
- **88:** `roster.remove_peer` has just returned that peer's channels; remove
  by key.
- **90, 75:** the signatures of a stored chain cannot go stale; only time and
  revocation can.
- **91:** `evict_expired` has no production caller. `insert` returns `Ok(())`
  when it drops the token.
- **92:** found by two passes. Entries leave only when the peer fails.
- **94, 96, 97:** opt-in features (`with_subnet_control_channel`,
  `with_replication`, `enable_greedy_dataforts`).
- **98:** each session owns maps with 4 × CPUs shards; `DashMap::iter` locks
  every shard. The `compact-buffers` build already uses 4. The ranked plan
  sized issue 34 from a model of the loop that does not include this.
- **101:** velocity is sampled once per receive, and the worker does not
  receive while a batch is in flight.

## Low

| # | Issue | Difficulty | Uplift | Evidence |
|---|---|---|---|---|
| 104 | Dynamic scaling is on by default, but nothing outside tests starts its monitor (`src/config.rs:72`, `src/bus.rs:531`) | Easy | A few ns per event; the metrics are never read | Read |
| 105 | Every C ABI call does two `SeqCst` writes on one shared counter (`src/ffi/mod.rs:384`) † | Easy | ~10–20 ns per call; multi-threaded ingest from C stops sharing a cache line | Estimate |
| 106 | A keep-alive re-signs the origin's whole era and rebuilds its union on every receiver (`wire/src/cap_part/emit.rs:408`) † | Medium | 7–9 ms under the parts lock per keep-alive for an 8,192-entry origin | Estimate |
| 107 | Per-origin leftovers in the parts plane: a dedup `retain` per failed peer, two sets never pruned (`net/capability_parts.rs:499`, `:1485`) † | Easy | ~0.5 ms per failed peer; tens of bytes leaked per departed peer | Estimate |
| 108 | A range pull re-hashes the whole event for each 256 KiB window (`net/redex/replication_range.rs:107`) † | Easy | A 4 MiB chunk hashes 64 MiB in total; a 64 MiB event 16 GiB | Read |
| 109 | Fsync-policy workers call `sync_all` on async workers (`net/redex/file.rs:305`) † | Easy | One worker blocked per busy file under `EveryN`; the default is `Never` | Read |
| 110 | The Cortex fold reads and folds its whole backlog without yielding (`net/cortex/adapter.rs:959`) † | Easy | A stall the length of the backlog at open | Read |
| 111 | `open_file` reads and hashes the file while holding a map shard lock (`net/redex/manager.rs:749`) † | Medium | Other opens on that shard wait for the read | Read |
| 112 | Small migration leaks: one record per migrated-in daemon, one sequence per origin (`net/subprotocol/migration_handler.rs`) † | Easy | Bytes per migration | Read |
| 113 | Python Deck parses a JSON snapshot every 100 ms; Go nRPC and stream inbox copy each payload twice each way † | Easy | ~0.5 ms per 69 KiB snapshot; under 1 µs per packet | Estimate |

## Effect on the ranked plan

| Plan issue | What this audit found |
|---|---|
| 5 (publish authorization, fixed) | The fix covers a chain installed with `set_publish_chain`. A grant held in the `TokenCache`, which is what `Identity::install_token` produces, is still verified on every publish (75). The plan's 0.33 µs was measured on the first path. Not timed here |
| 14 (parts housekeeping, fixed) | Only the whole-second expiries moved. The repair planner and the prune still walk every origin per pass (67), so "~1.5% of a core at 20,000 origins" is not reached. Not timed here |
| 34 (retransmit tick) | The cost is per peer × shard as well as per stream (98) |
| 10 (JetStream fetch per event) | A poll also costs one `info` call per shard and fetches twice what it returns (83). Since 2026-12-23 a poll reads up to 1,024 messages or 8 MiB per round trip by batched direct get, and one at a time from a server older than 2.11 |
| 43 (MeshOS and Deck snapshots) | The snapshots grow with every daemon ever registered (81) |
| 3 (replay guard caps, fixed) | A second limit, 64 calls in flight per caller, sits behind it (55) |
| "Not re-checked" list | Python Deck parsing, Go nRPC and inbox copies, and MCP catalog fingerprints all hold and are small (113, 100). Go dedup is negligible. Deck `BlobsTail` is still unchecked |

## Checked and found fine

So that these are not looked at again without new evidence:

- **Bus:** ring push and pop, shard selection, the striped in-flight counter,
  batch retries, the flush and shutdown loops, the Redis `MULTI/EXEC` per
  batch, the JetStream publish window.
- **Mesh data plane:** the subscriber roster and its per-peer index, the
  `AuthGuard` probe per subscriber, payload sharing across subscribers, the
  inbound subprotocol dispatch, stream inboxes (bounded, drop and count).
- **Control plane:** heartbeat sends, the failure detector's own pass, route and
  edge sweeps, route withdrawal, the redial supervisor.
- **Wire:** the replay window (a forward jump over 1,024 resets it and does not
  kill the session), ack and NACK processing, packet build (one copy, sealed in
  place), RTC reassembly bounds. There is no in-session rekey.
- **Capabilities:** the fold's apply, expiry wheel and tag index; `call_service`
  resolution; the announce side's rate limits; part dedup before verification.
- **Organizations:** the replay guard after its fix; the revocation store's read
  path; the scoped relay gate's bounds; `org_stream_registry.rs` and
  `org_stream_lifecycle.rs` are test models, not production.
- **Storage and RPC:** Redex reads (binary searches), the new piece-list
  segment, the replication runtime's bounds, the server's in-flight tables in
  `cortex/rpc.rs`, the client's pending table.
- **Compute:** the daemon registry, standby groups (replay log capped at 65,536
  entries and 64 MiB), migration event buffers, MeshOS rings and queues, the
  aggregator.
- **Payments outside issues 4 and 29:** HTTP clients are built once per object;
  the billing log appends through one cached handle.
- **No production caller in the tree:** `LoadBalancer`, `MetadataStore`,
  `ApiRegistry`, `SafetyEnforcer`, `DiffEngine`, `NetRouter::route_packet`, the
  reconcile loop's pull and start actions.

## Not examined

`net/mod.rs` (the older point-to-point adapter), sensing sweeps (off by
default), `capability_parts_org.rs`, `mesh_rpc_resilience.rs` (retries and
hedging), most of the MeshDB executor, `blob_tree.rs`, `cdc.rs`,
`meshos/ice.rs`, the compute group files, the authority ceremony code in
`org_authority.rs`, the leaf beyond its timers, Deck rendering and `BlobsTail`.

Two things outside performance were noticed and not verified:

- `net_poll`'s buffer-too-small path (`src/ffi/mod.rs:1325`) assumes the
  adapter can be read again; a consume-once adapter would lose the page.
- The default shard count is the local CPU count, so a consumer host with fewer
  cores than the producer would not poll the upper shards.

## Measurements

Taken 2026-12-19 on a Windows 11 workstation, **dev profile** (no
optimization), with temporary integration tests that were deleted afterwards.
Each row is one run. The rates say which path a packet took, not how fast an
optimized build is.

| Measured | Result |
|---|---|
| A UDP socket bound to 127.0.0.1 sending to a non-loopback address | Windows: error 10051. Linux: `EINVAL` |
| 4 MiB chunk transfer, both nodes bound to 127.0.0.1 | 0.057 s, 71,400 KiB/s |
| The same, both nodes bound to the machine's LAN address | 6.64 s, 617 KiB/s |
| 1 MiB chunk transfer, the same pair | 0.014 s against 1.60 s |
| 1 MiB chunk through a delaying proxy | See the table under issue 53 |
| In-memory Redex file, 16 MiB retention, 1 MiB appends | Append 4,096 fails at 4.00 GiB and stays failed |
| `tokio::time::sleep(100 µs)`, mean of 200–500 | Windows 14.9 ms; Linux 1.21 ms |
| `tokio::time::sleep(1 ms)` | Windows 15.1 ms; Linux 2.11 ms |
| `tokio::time::sleep(25 ms)` | Windows 31.6 ms; Linux 26.1 ms |

Linux figures are from a `rust:1` container on Docker Desktop (WSL2 kernel
6.6), release build of a ten-line program.

**Limits.**

- The LAN-address run is one machine with no real latency or loss, so 617 KiB/s
  is an upper bound for issue 52 on a real link.
- The proxy for issue 53 inherits Windows timer granularity, so each nominal
  round trip is 15–30 ms longer than stated. The count of frames sent per frame
  needed does not depend on that.
- Every other cost in this document is arithmetic or an estimate. In
  particular 61, 63, 65, 67–69 and 98 rest on an assumed time per item and
  should be timed before they are scheduled.
