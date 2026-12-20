/*
 * net_cortex.h — RedEX, CortEX (Tasks + Memories adapters), and NetDb
 *                C ABI shipped from `libnet` when the cdylib is built
 *                with `--features "netdb redex-disk"`.
 *
 * Self-contained: only depends on `<stdint.h>` and `<stddef.h>`. Returns
 * raw `int` codes (zero = success, non-zero = NetError variant). For the
 * shared error enum see `net.h`. Mirror of the contents the Go binding
 * previously read inline from `net.go.h`.
 *
 * Watch / tail cursors:
 *   * `next(cursor, timeout_ms, &out_json, &out_len)` returns:
 *       `0`                 — event delivered; *out_json owned by caller
 *       `NET_STREAM_TIMEOUT`— no event within timeout_ms
 *       `NET_STREAM_ENDED`  — cursor reached end-of-stream
 *       negative            — net_error_t
 *     Caller frees *out_json via `net_free_string` (declared in `net.h`)
 *     when `0` is returned.
 */

#ifndef NET_CORTEX_H
#define NET_CORTEX_H

#include <stdint.h>
#include <stddef.h>

/* Return codes of this surface (src/ffi/cortex.rs), beside the shared
 * net_error_t codes of net.h. */
#define NET_ERR_TIMEOUT        1     /* deadline passed; a token wait or poll */
#define NET_ERR_STREAM_ENDED   2     /* the stream or cursor ended            */
#define NET_ERR_WRONG_ORIGIN   -104  /* token from another origin             */
#define NET_ERR_QUEUE_FULL     -105  /* read-your-writes wait queue saturated */
#define NET_ERR_FOLD_STOPPED   -106  /* the fold stopped; the write never lands */
#define NET_ERR_PANIC          -108  /* panic caught at the boundary          */
#define NET_ERR_WRONG_CHANNEL  -160  /* token from another channel            */
#ifndef NET_ERR_FEATURE_NOT_BUILT
#define NET_ERR_FEATURE_NOT_BUILT  -107  /* the feature behind this call was not built */
#endif

#ifdef __cplusplus
extern "C" {
#endif

/* Opaque handle types */
typedef struct net_redex_s           net_redex_t;
typedef struct net_redex_file_s      net_redex_file_t;
typedef struct net_redex_tail_s      net_redex_tail_t;
typedef struct net_tasks_adapter_s   net_tasks_adapter_t;
typedef struct net_tasks_watch_s     net_tasks_watch_t;
typedef struct net_workflow_adapter_s net_workflow_adapter_t;
typedef struct net_shard_group_s     net_shard_group_t;
typedef struct net_trigger_engine_s  net_trigger_engine_t;
typedef struct net_memories_adapter_s net_memories_adapter_t;
typedef struct net_memories_watch_s  net_memories_watch_t;
typedef struct net_view_adapter_s    net_view_adapter_t;
typedef struct net_view_watch_s      net_view_watch_t;
typedef struct net_netdb_s           net_netdb_t;

/* ---- Redex manager ---- */
net_redex_t* net_redex_new(const char* persistent_dir);
void         net_redex_free(net_redex_t* handle);

/* ---- Replication, greedy Dataforts, data gravity -------------------------
 *
 * `mesh_arc` is the boxed Arc from net_mesh_arc_clone (net.go.h, where it is
 * typedef'd net_compute_mesh_arc_t). Each enable function CONSUMES it on
 * every return code: never free it afterwards. Returns 0, -1 (NULL
 * handle), -8 (ShuttingDown), -2/-3 (bad config string / JSON), -103
 * (NET_ERR_REDEX: validation or install failure), or -107 when libnet was
 * built without the feature. Prometheus text is freed with net_free_string;
 * it is "" when the surface isn't enabled and NULL on a NULL / closing
 * handle; the greedy text is also NULL when libnet was built without
 * dataforts.
 */
struct net_compute_mesh_arc_s;

int      net_redex_enable_replication(net_redex_t* redex,
                                      struct net_compute_mesh_arc_s* mesh_arc);
int      net_redex_disable_replication(net_redex_t* redex);
uint32_t net_redex_replication_runtime_count(const net_redex_t* redex);
char*    net_redex_replication_prometheus_text(const net_redex_t* redex);

int      net_redex_enable_greedy_dataforts(net_redex_t* redex,
                                           struct net_compute_mesh_arc_s* mesh_arc,
                                           const char* config_json);
int      net_redex_disable_greedy_dataforts(net_redex_t* redex);
uint32_t net_redex_greedy_cached_channel_count(const net_redex_t* redex);
/* Read path into the greedy cache: 0 with *out_file set on a hit (read with
 * net_redex_file_read_range / _tail, free with net_redex_file_free), 0 with
 * *out_file = NULL when the channel isn't cached or greedy is off. A hit
 * counts as a served read and, under gravity, heat. -1 for a NULL argument
 * (nothing written through a NULL out_file), -103 for an invalid name. The
 * file belongs to the greedy runtime: free the handle, never
 * net_redex_file_close it, or the cache stops admitting that channel. */
int      net_redex_greedy_cache_for(const net_redex_t* redex,
                                    const char* channel,
                                    net_redex_file_t** out_file);
char*    net_redex_greedy_prometheus_text(const net_redex_t* redex);

int      net_redex_enable_gravity_for_greedy(net_redex_t* redex,
                                             struct net_compute_mesh_arc_s* mesh_arc,
                                             const char* config_json);
int      net_redex_disable_gravity_for_greedy(net_redex_t* redex);

/* ---- RedexFile ---- */
int  net_redex_open_file(net_redex_t* redex, const char* name,
                         const char* config_json,
                         net_redex_file_t** out_handle);
void net_redex_file_free(net_redex_file_t* handle);
int  net_redex_file_append(net_redex_file_t* handle, const uint8_t* payload,
                           size_t len, uint64_t* out_seq);
uint64_t net_redex_file_len(net_redex_file_t* handle);
int  net_redex_file_read_range(net_redex_file_t* handle,
                               uint64_t start, uint64_t end,
                               char** out_json, size_t* out_len);
/* The same events with the payloads as bytes, not hex inside JSON. One
 * buffer of records, oldest first; free it with net_free_bytes(*out_buf,
 * *out_len) from net.h. An empty range writes NULL and 0. A record is
 *   u64 seq, u32 checksum, u32 flags (bit 0: stored inline),
 *   u64 payload_len, then payload_len bytes,
 * little-endian, with no padding: read the fields with memcpy. */
int  net_redex_file_read_range_bytes(net_redex_file_t* handle,
                                     uint64_t start, uint64_t end,
                                     uint8_t** out_buf, size_t* out_len);
int  net_redex_file_sync(net_redex_file_t* handle);
/* Apply the file's retention caps now (and compact a persistent file).
 * Retention does NOT run on append: a configured cap is not enforced until
 * a sweep runs, on a replicated channel as much as any other. Call from a
 * periodic task. Returns 0, -1 (NULL handle), -8 (ShuttingDown: the handle
 * is being freed), or -103 (NET_ERR_REDEX) when a persistent file's
 * on-disk compaction failed; nothing is evicted then, so the cap is still
 * unapplied and the next sweep retries. */
int  net_redex_file_sweep_retention(net_redex_file_t* handle);
/* The same, for every file the manager has open. Every file is swept even
 * when one fails. Returns 0, -1 (NULL handle), -8 (ShuttingDown), or -103
 * (NET_ERR_REDEX) when at least one file's compaction failed. */
int  net_redex_sweep_retention(net_redex_t* handle);
int  net_redex_file_close(net_redex_file_t* handle);

int  net_redex_file_tail(net_redex_file_t* handle, uint64_t from_seq,
                         net_redex_tail_t** out_cursor);
int  net_redex_tail_next(net_redex_tail_t* cursor, uint32_t timeout_ms,
                         char** out_json, size_t* out_len);
/* The same, with the event as one net_redex_file_read_range_bytes record;
 * free it with net_free_bytes(*out_buf, *out_len). Any return but 0 writes
 * NULL and 0. */
int  net_redex_tail_next_bytes(net_redex_tail_t* cursor, uint32_t timeout_ms,
                               uint8_t** out_buf, size_t* out_len);
void net_redex_tail_free(net_redex_tail_t* cursor);

/* ---- Tasks adapter ---- */
int  net_tasks_adapter_open(net_redex_t* redex, uint64_t origin_hash,
                            int persistent, net_tasks_adapter_t** out_handle);
int  net_tasks_adapter_close(net_tasks_adapter_t* handle);
void net_tasks_adapter_free(net_tasks_adapter_t* handle);

int  net_tasks_create(net_tasks_adapter_t* handle, uint64_t id,
                      const char* title, uint64_t now_ns, uint64_t* out_seq);
int  net_tasks_rename(net_tasks_adapter_t* handle, uint64_t id,
                      const char* new_title, uint64_t now_ns, uint64_t* out_seq);
int  net_tasks_complete(net_tasks_adapter_t* handle, uint64_t id,
                        uint64_t now_ns, uint64_t* out_seq);
int  net_tasks_delete(net_tasks_adapter_t* handle, uint64_t id,
                      uint64_t* out_seq);
int  net_tasks_wait_for_seq(net_tasks_adapter_t* handle, uint64_t seq,
                            uint32_t timeout_ms);

/* The adapter's channel hash: the middle field of every token it issues.
 * Sequence numbers are per channel, so a token is (origin, channel, seq).
 * Returns 0, -1 for a NULL argument (nothing written), or -8
 * (NET_ERR_SHUTTING_DOWN) while the adapter is being freed. */
int  net_tasks_channel_hash(net_tasks_adapter_t* handle, uint64_t* out_hash);

/* Read-your-writes: wait until the fold has applied the write named by
 * (origin_hash, channel_hash, seq). timeout_ms 0 POLLS once (unlike
 * wait_for_seq, where 0 waits indefinitely). Returns 0; 1
 * (NET_ERR_TIMEOUT) on deadline; -104 (NET_ERR_WRONG_ORIGIN) if
 * origin_hash is not this adapter's; -160 (NET_ERR_WRONG_CHANNEL) if
 * channel_hash is not this adapter's; -105 (NET_ERR_QUEUE_FULL); -106
 * (NET_ERR_FOLD_STOPPED). */
int  net_tasks_wait_for_token(net_tasks_adapter_t* handle, uint64_t origin_hash,
                          uint64_t channel_hash, uint64_t seq,
                          uint32_t timeout_ms);
int  net_tasks_list(net_tasks_adapter_t* handle, const char* filter_json,
                    char** out_json, size_t* out_len);
int  net_tasks_snapshot_and_watch(net_tasks_adapter_t* handle,
                                  const char* filter_json,
                                  char** out_snapshot, size_t* out_snapshot_len,
                                  net_tasks_watch_t** out_cursor);
int  net_tasks_watch_next(net_tasks_watch_t* cursor, uint32_t timeout_ms,
                          char** out_json, size_t* out_len);
void net_tasks_watch_free(net_tasks_watch_t* cursor);

/* ---- Task lifecycle (WorkflowAdapter) ----
 *
 * A single-writer RedEX chain folded into per-task { step, status,
 * attempts }. Status is a small integer code on the wire:
 *   0 submitted | 1 running | 2 waiting | 3 blocked | 4 done | 5 failed
 * Each transition entry returns the RedEX append sequence in *out_seq.
 */
typedef struct {
    uint64_t submitted;
    uint64_t running;
    uint64_t waiting;
    uint64_t blocked;
    uint64_t done;
    uint64_t failed;
} net_workflow_status_counts_t;

int  net_workflow_adapter_open(net_redex_t* redex, uint64_t origin_hash,
                               int persistent,
                               net_workflow_adapter_t** out_handle);
void net_workflow_adapter_free(net_workflow_adapter_t* handle);

int  net_workflow_submit(net_workflow_adapter_t* handle, uint64_t id, uint64_t* out_seq);
int  net_workflow_start(net_workflow_adapter_t* handle, uint64_t id, uint64_t* out_seq);
int  net_workflow_wait(net_workflow_adapter_t* handle, uint64_t id, uint64_t* out_seq);
int  net_workflow_block(net_workflow_adapter_t* handle, uint64_t id, uint64_t* out_seq);
int  net_workflow_complete(net_workflow_adapter_t* handle, uint64_t id, uint64_t* out_seq);
int  net_workflow_fail(net_workflow_adapter_t* handle, uint64_t id, uint64_t* out_seq);
int  net_workflow_advance(net_workflow_adapter_t* handle, uint64_t id, uint64_t* out_seq);
int  net_workflow_retry(net_workflow_adapter_t* handle, uint64_t id, uint64_t* out_seq);
int  net_workflow_delete(net_workflow_adapter_t* handle, uint64_t id, uint64_t* out_seq);
int  net_workflow_link(net_workflow_adapter_t* handle, uint64_t parent,
                       uint64_t child, uint64_t* out_seq);
int  net_workflow_request_cancel(net_workflow_adapter_t* handle, uint64_t id,
                                 uint64_t* out_seq);

int  net_workflow_get(net_workflow_adapter_t* handle, uint64_t id,
                      int* out_found, uint32_t* out_step,
                      int* out_status, uint32_t* out_attempts);
int  net_workflow_is_cancel_requested(net_workflow_adapter_t* handle, uint64_t id,
                                      int* out_bool);
int  net_workflow_status_counts(net_workflow_adapter_t* handle,
                                net_workflow_status_counts_t* out);
int  net_workflow_wait_for_seq(net_workflow_adapter_t* handle, uint64_t seq,
                               uint32_t timeout_ms);

/* ---- Tier 2: shards (fan-out / fan-in) ----
 * try_join's *out_kind: 0 submitted (reduce at *out_seq) | 1 already |
 * 2 pending | 3 failed (up to `cap` failed ids in out_failed, total in
 * *out_failed_count). */
int  net_shard_group_new(const uint64_t* shards, size_t n, uint64_t reduce,
                         net_shard_group_t** out_handle);
void net_shard_group_free(net_shard_group_t* handle);
int  net_workflow_fan_out(net_workflow_adapter_t* handle,
                          net_shard_group_t* group, uint64_t* out_seq);
int  net_workflow_try_join(net_workflow_adapter_t* handle,
                           net_shard_group_t* group, int* out_kind,
                           uint64_t* out_seq, uint64_t* out_failed, size_t cap,
                           size_t* out_failed_count);

/* ---- Tier 2: triggers ----
 * Bound to a WorkflowAdapter (reads its state internally). Actions are
 * (kind, id) pairs: kind 0 = submit, 1 = start. on_task_change / on_tick
 * fill the parallel out_kinds[]/out_ids[] up to `cap`, total in *out_count.
 *
 * IMPORTANT: on_task_change and on_tick are CONSUMING and SINGLE-SHOT —
 * they fire AND disarm the matching triggers on every call, whether or not
 * the out-buffers are NULL. Do NOT size them with a "probe with NULL to
 * learn *out_count, then fill" two-pass (the safe idiom for the read-only
 * getters net_workflow_subtree / net_mesh_match_islands): the probe
 * pass would fire + discard the actions and the fill pass would find
 * nothing armed. Size the buffer up front (net_trigger_armed_count is an
 * upper bound — fired is a subset of armed) and call ONCE. If *out_count
 * exceeds `cap` the surplus actions are lost (they were already
 * disarmed), so never under-size the buffer. */
int  net_trigger_engine_new(net_workflow_adapter_t* handle,
                            net_trigger_engine_t** out_handle);
void net_trigger_engine_free(net_trigger_engine_t* handle);
int  net_trigger_arm_after_task(net_trigger_engine_t* handle, uint64_t task,
                                int action_kind, uint64_t action_id);
int  net_trigger_arm_after_terminal(net_trigger_engine_t* handle, uint64_t task,
                                    int action_kind, uint64_t action_id);
int  net_trigger_on_task_change(net_trigger_engine_t* handle, uint64_t task,
                                uint64_t tick, int* out_kinds, uint64_t* out_ids,
                                size_t cap, size_t* out_count);
int  net_trigger_armed_count(net_trigger_engine_t* handle, size_t* out);
int  net_trigger_arm_at_tick(net_trigger_engine_t* handle, uint64_t tick,
                             int action_kind, uint64_t action_id);
int  net_trigger_arm_if_result(net_trigger_engine_t* handle, uint64_t task,
                               const char* key, const char* value,
                               int action_kind, uint64_t action_id);
int  net_trigger_record_result(net_trigger_engine_t* handle, uint64_t task,
                               const char* key, const char* value);
int  net_trigger_on_tick(net_trigger_engine_t* handle, uint64_t now,
                         int* out_kinds, uint64_t* out_ids, size_t cap,
                         size_t* out_count);
int  net_workflow_subtree(net_workflow_adapter_t* handle, uint64_t id,
                          uint64_t* out_ids, size_t cap, size_t* out_count);
int  net_workflow_snapshot(net_workflow_adapter_t* handle, uint8_t* out_bytes,
                           size_t cap, size_t* out_len, uint64_t* out_last_seq,
                           int* out_has_last_seq);
int  net_workflow_open_from_snapshot(net_redex_t* redex, uint64_t origin_hash,
                                     int persistent, const uint8_t* state_bytes,
                                     size_t state_len, uint64_t last_seq,
                                     int has_last_seq,
                                     net_workflow_adapter_t** out_handle);

/* ---- Memories adapter ---- */
int  net_memories_adapter_open(net_redex_t* redex, uint64_t origin_hash,
                               int persistent, net_memories_adapter_t** out_handle);
int  net_memories_adapter_close(net_memories_adapter_t* handle);
void net_memories_adapter_free(net_memories_adapter_t* handle);

/* `input_json` carries all store/retag parameters because Go strings
 * and tag lists are awkward to marshal one-field-at-a-time across cgo.
 * Shape: {"id": <u64>, "content": <str>, "tags": [<str>...],
 *         "source": <str>, "now_ns": <u64>}.
 * Retag shape drops `content` / `source`. */
int  net_memories_store(net_memories_adapter_t* handle,
                        const char* input_json, uint64_t* out_seq);
int  net_memories_retag(net_memories_adapter_t* handle,
                        const char* input_json, uint64_t* out_seq);
int  net_memories_pin(net_memories_adapter_t* handle, uint64_t id,
                      uint64_t now_ns, uint64_t* out_seq);
int  net_memories_unpin(net_memories_adapter_t* handle, uint64_t id,
                        uint64_t now_ns, uint64_t* out_seq);
int  net_memories_delete(net_memories_adapter_t* handle, uint64_t id,
                         uint64_t* out_seq);
int  net_memories_wait_for_seq(net_memories_adapter_t* handle, uint64_t seq,
                               uint32_t timeout_ms);

/* The adapter's channel hash: the middle field of every token it issues.
 * Sequence numbers are per channel, so a token is (origin, channel, seq).
 * Returns 0, -1 for a NULL argument (nothing written), or -8
 * (NET_ERR_SHUTTING_DOWN) while the adapter is being freed. */
int  net_memories_channel_hash(net_memories_adapter_t* handle, uint64_t* out_hash);

/* Read-your-writes: wait until the fold has applied the write named by
 * (origin_hash, channel_hash, seq). timeout_ms 0 POLLS once (unlike
 * wait_for_seq, where 0 waits indefinitely). Returns 0; 1
 * (NET_ERR_TIMEOUT) on deadline; -104 (NET_ERR_WRONG_ORIGIN) if
 * origin_hash is not this adapter's; -160 (NET_ERR_WRONG_CHANNEL) if
 * channel_hash is not this adapter's; -105 (NET_ERR_QUEUE_FULL); -106
 * (NET_ERR_FOLD_STOPPED). */
int  net_memories_wait_for_token(net_memories_adapter_t* handle, uint64_t origin_hash,
                          uint64_t channel_hash, uint64_t seq,
                          uint32_t timeout_ms);
int  net_memories_list(net_memories_adapter_t* handle, const char* filter_json,
                       char** out_json, size_t* out_len);
int  net_memories_snapshot_and_watch(net_memories_adapter_t* handle,
                                     const char* filter_json,
                                     char** out_snapshot, size_t* out_snapshot_len,
                                     net_memories_watch_t** out_cursor);
int  net_memories_watch_next(net_memories_watch_t* cursor, uint32_t timeout_ms,
                             char** out_json, size_t* out_len);
void net_memories_watch_free(net_memories_watch_t* cursor);

/* ---- Views: a keyed read model described as data ----
 *
 * A view folds a channel of JSON events into one row per key. It is
 * described by `config_json` (a key plus named reducers; see the docs)
 * and folded in Rust: no caller code runs inside it.
 *
 * Row keys cross this ABI as `key_json`: a JSON array of strings, one
 * per key component, or NULL for a view declared without a key. Rows
 * come back as JSON objects; a row that does not exist is the JSON text
 * `null`. Every `char** out_json` is freed with net_free_string.
 *
 * Open returns 0; -3 (NET_ERR_INVALID_JSON) when the config is rejected;
 * -103 (NET_ERR_REDEX) for a bad channel name; -101
 * (NET_ERR_CORTEX_FOLD) if the open failed, which includes a snapshot
 * taken under a different config. `out_error` may be NULL; when it is
 * not, it receives a message for those failures (free with
 * net_free_string) and NULL otherwise. */
int  net_view_adapter_open(net_redex_t* redex, const char* channel,
                           uint64_t origin_hash, const char* config_json,
                           int persistent, net_view_adapter_t** out_handle,
                           char** out_error);
/* `state_bytes` / `state_len` / `last_seq` / `has_last_seq` are what
 * net_view_snapshot returned for the SAME channel and config. */
int  net_view_adapter_open_from_snapshot(net_redex_t* redex, const char* channel,
                                         uint64_t origin_hash,
                                         const char* config_json, int persistent,
                                         const uint8_t* state_bytes,
                                         size_t state_len, uint64_t last_seq,
                                         int has_last_seq,
                                         net_view_adapter_t** out_handle,
                                         char** out_error);
int  net_view_adapter_close(net_view_adapter_t* handle);
void net_view_adapter_free(net_view_adapter_t* handle);
int  net_view_channel_hash(net_view_adapter_t* handle, uint64_t* out_hash);
/* 1 while the fold runs; 0 once it has stopped (after a close, or after
 * "on_error": "stop" halted it); negative on error. */
int  net_view_is_running(net_view_adapter_t* handle);
/* Append one event given as JSON text. -3 (NET_ERR_INVALID_JSON) if the
 * text is not JSON; -100 (NET_ERR_CORTEX_CLOSED) after a close; -101
 * (NET_ERR_CORTEX_FOLD) for any other failure. After "on_error": "stop"
 * halted the fold, the append still succeeds (0) but is never folded:
 * check net_view_is_running, or wait with net_view_wait_for_seq (-106). */
int  net_view_ingest(net_view_adapter_t* handle, const char* payload_json,
                     uint64_t* out_seq);
int  net_view_get(net_view_adapter_t* handle, const char* key_json,
                  char** out_json, size_t* out_len);
/* Rows in key order as [{"key":[...],"row":{...}}, ...]. `options_json`
 * is NULL for every row, or {"prefix":[...],"after":[...],"limit":N}
 * with any of the three; an unknown member is -3. */
int  net_view_list(net_view_adapter_t* handle, const char* options_json,
                   char** out_json, size_t* out_len);
int  net_view_count(net_view_adapter_t* handle, uint64_t* out_count);
/* {"applied":N,"payload_errors":N,"key_errors":N,"type_errors":N,
 *  "overflow_errors":N,"cap_drops":N,"last_error_seq":N|null} */
int  net_view_stats(net_view_adapter_t* handle, char** out_json, size_t* out_len);
/* The config in canonical form: defaults filled in, keys sorted. */
int  net_view_config_json(net_view_adapter_t* handle, char** out_json,
                          size_t* out_len);
/* State plus the log position it reflects. Free the bytes with
 * net_view_free_snapshot, passing the same (bytes, len).
 * *out_has_last_seq is 0 when no event had been folded. */
int  net_view_snapshot(net_view_adapter_t* handle, uint8_t** out_bytes,
                       size_t* out_len, uint64_t* out_last_seq,
                       int* out_has_last_seq);
void net_view_free_snapshot(uint8_t* bytes, size_t len);
/* timeout_ms 0 waits indefinitely. 0, 1 (NET_ERR_TIMEOUT) or -106
 * (NET_ERR_FOLD_STOPPED). */
int  net_view_wait_for_seq(net_view_adapter_t* handle, uint64_t seq,
                           uint32_t timeout_ms);
/* Read-your-writes; timeout_ms 0 POLLS once. Return codes as for
 * net_tasks_wait_for_token. */
int  net_view_wait_for_token(net_view_adapter_t* handle, uint64_t origin_hash,
                             uint64_t channel_hash, uint64_t seq,
                             uint32_t timeout_ms);
/* Follow one row. The first net_view_watch_next returns the row as it
 * is now; later calls return it each time it changes. timeout_ms 0
 * waits indefinitely. 0, 1 (NET_ERR_TIMEOUT), or 2
 * (NET_ERR_STREAM_ENDED) once the view's fold has stopped (after a
 * close, or "on_error": "stop"). Free the cursor with net_view_watch_free. */
int  net_view_watch(net_view_adapter_t* handle, const char* key_json,
                    net_view_watch_t** out_cursor);
int  net_view_watch_next(net_view_watch_t* cursor, uint32_t timeout_ms,
                         char** out_json, size_t* out_len);
void net_view_watch_free(net_view_watch_t* cursor);

/* ---- NetDb (cross-adapter bundle) ----
 *
 * Composes Tasks + Memories over a single Redex behind one handle.
 *
 * Open shape — `config_json`:
 *   { "origin_hash": <u64>, "persistent": <bool>,
 *     "with_tasks": <bool>, "with_memories": <bool> }
 *
 * Snapshot wire format is the postcard encoding of `NetDbSnapshot`. Bundles
 * captured here round-trip with the Rust, napi, and PyO3 surfaces.
 *
 * `net_netdb_tasks` / `net_netdb_memories` hand out independent Arc-cloned
 * adapter handles — freeing them does NOT close the underlying adapter, and
 * the NetDb itself can be freed before the adapter clones. Errors collapse
 * to `NET_ERR_NETDB`. */
int  net_netdb_open(net_redex_t* redex, const char* config_json,
                    net_netdb_t** out_handle);
int  net_netdb_open_from_snapshot(net_redex_t* redex, const char* config_json,
                                  const uint8_t* bundle, size_t bundle_len,
                                  net_netdb_t** out_handle);
int  net_netdb_snapshot(net_netdb_t* handle,
                        uint8_t** out_bytes, size_t* out_len);
void net_netdb_free_bundle(uint8_t* bytes, size_t len);
int  net_netdb_tasks(net_netdb_t* handle, net_tasks_adapter_t** out_handle);
int  net_netdb_memories(net_netdb_t* handle, net_memories_adapter_t** out_handle);
int  net_netdb_close(net_netdb_t* handle);
void net_netdb_free(net_netdb_t* handle);

#ifdef __cplusplus
}
#endif

#endif /* NET_CORTEX_H */
