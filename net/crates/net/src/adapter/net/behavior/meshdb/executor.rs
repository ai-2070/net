//! `MeshQueryExecutor` — walks an [`ExecutionPlan`] and produces
//! [`ResultRow`]s.
//!
//! Phase B-2 lands the trait surface + a single-node
//! [`LocalMeshQueryExecutor`] that reads events through a
//! pluggable [`ChainReader`] abstraction. Federation
//! (cross-node fan-out, fold-on-relay, partial-result resume)
//! lands in Phase B-4 once the 3-node integration harness is
//! in place.
//!
//! # Surface
//!
//! - [`ChainReader`] — lower-level read primitive that maps a
//!   chain origin hash (`u64`) to event payloads. Decouples the
//!   executor from the substrate's channel-keyed storage so the
//!   integration layer can pick its own origin→channel
//!   resolution strategy.
//! - [`MeshQueryExecutor`] — async user-facing trait. Returns a
//!   [`RunningQuery`] carrying a row stream + a [`QueryHandle`]
//!   for cancellation.
//! - [`LocalMeshQueryExecutor`] — the Phase B-2 implementation
//!   for single-node reads. Handles atomic operators
//!   (`AtRead` / `BetweenRead` / `LatestRead`); composite
//!   operators surface `MeshError::PlannerError` until their
//!   phase activates.
//!
//! # Cancellation
//!
//! [`QueryHandle::cancel`] flips a shared `AtomicBool`. The
//! executor checks it between operator steps and surfaces
//! [`MeshError::QueryCancelled`]. Cancellation is cooperative —
//! a long-running read won't be interrupted mid-syscall, but
//! the next row boundary will exit the stream.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::Stream;
use futures::StreamExt;

use super::error::MeshError;
use super::planner::{ExecutionPlan, JoinKeyMode, JoinStrategy, OperatorNode, OperatorPlan};
use super::query::{
    AggregateRowPayload, AggregateValue, GroupKey, JoinKind, JoinedRowPayload,
    NumericAggregateKind, NumericReductionKind, ResultRow, SeqNum, WindowBoundary, WindowSpec,
};

/// Unique id for a running query. Currently a monotonically-
/// increasing `u64` per executor; surfaces through metrics and
/// the [`QueryHandle`] for cross-referencing.
pub type QueryId = u64;

/// Row stream returned by an executor. Pinned + boxed so the
/// trait stays object-safe and consumers can write
/// `&mut dyn Stream<...>`.
pub type ResultStream = Pin<Box<dyn Stream<Item = Result<ResultRow, MeshError>> + Send>>;

/// A handle to an in-flight query. Returned alongside the row
/// stream so callers can cancel a query without dropping the
/// stream (the stream itself short-circuits to
/// [`MeshError::QueryCancelled`] on the next row boundary).
///
/// Cheap to clone; the cancel flag is shared.
#[derive(Clone, Debug)]
pub struct QueryHandle {
    id: QueryId,
    cancel: Arc<AtomicBool>,
}

impl QueryHandle {
    /// Construct a fresh handle with the given id. The cancel
    /// flag starts cleared. Used by both [`LocalMeshQueryExecutor`]
    /// and the federated executor in `super::federated`.
    pub fn new(id: QueryId) -> Self {
        Self {
            id,
            cancel: Arc::new(AtomicBool::new(false)),
        }
    }

    /// The query's id.
    pub fn id(&self) -> QueryId {
        self.id
    }

    /// Signal cancellation. The row stream will surface
    /// [`MeshError::QueryCancelled`] at its next yield point.
    /// Idempotent.
    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::SeqCst);
    }

    /// Whether [`Self::cancel`] has been called.
    pub fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::SeqCst)
    }
}

/// A running query — a [`QueryHandle`] for cancellation paired
/// with the [`ResultStream`] of rows.
pub struct RunningQuery {
    /// Handle for cancel + id.
    pub handle: QueryHandle,
    /// Stream of rows. Terminates either when the operator
    /// tree is exhausted or when the handle's cancel flag is
    /// flipped.
    pub rows: ResultStream,
}

impl std::fmt::Debug for RunningQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunningQuery")
            .field("handle", &self.handle)
            .field("rows", &"<stream>")
            .finish()
    }
}

/// Lower-level read primitive consumed by the executor.
///
/// Decouples the executor from the substrate's channel-keyed
/// storage: an integration-layer implementor decides how to
/// resolve a chain origin hash (`u64`) into a readable chain
/// (e.g. by maintaining a secondary `origin → ChannelName`
/// index and dispatching to a `Redex` manager).
///
/// Methods are synchronous because the underlying RedEX read
/// API is synchronous (mmap-backed). The async dimension lives
/// at the [`MeshQueryExecutor`] level for cross-node fan-out.
pub trait ChainReader: Send + Sync {
    /// Read the event at `seq` from chain `origin`. `None` if
    /// the chain is unknown, the seq has been evicted, or
    /// never written.
    fn read_one(&self, origin: u64, seq: SeqNum) -> Option<Vec<u8>>;

    /// Read events in `[start, end)` from chain `origin`.
    /// Returns `(seq, payload)` pairs in seq-asc order. Evicted
    /// entries are silently skipped, matching RedEX semantics.
    fn read_range(&self, origin: u64, start: SeqNum, end: SeqNum) -> Vec<(SeqNum, Vec<u8>)>;

    /// The tip seq for `origin`, or `None` if the chain has
    /// never been written or is unknown.
    fn latest_seq(&self, origin: u64) -> Option<SeqNum>;
}

/// Per-call execution options. Phase F surfaces caching
/// here: callers either accept the default
/// `TimeBound { ttl: 5s }` policy or pass `Permanent` for
/// queries they know are over a closed substrate range
/// (`At` / bounded `Between`). [`Self::bypass_cache`] skips
/// both lookup and writeback for diagnostics + authoritative
/// reads.
///
/// # Received from a peer
///
/// A federated caller sends its options with each request
/// ([`super::protocol::MeshDbRequest::Execute`]), and the server
/// runs the plan with them as received (BUG_AUDIT_2026_11_14
/// MDB-09). Neither field lets a peer do more than it already can
/// by choosing its plan, so neither is clamped:
///
/// - `bypass_cache` only skips the server cache's lookup and
///   writeback for this one query. The work it forces is the work
///   of any cache miss, which a peer can already cause by sending a
///   plan the cache has not seen.
/// - `cache_policy` sets how long the entry this query writes back
///   survives, and how old an entry this query will accept. The
///   entry's rows are always the server's own result, and every
///   other request applies its own freshness bound on lookup
///   ([`super::cache::CachedResult::is_fresh_for`]), so a long or
///   `Permanent` policy cannot make anyone else read older rows
///   than they asked for; the LRU's entry and byte bounds still
///   apply. Any `ttl` is safe, `Duration::MAX` included: expiry
///   compares an elapsed time against it and never adds to it.
#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ExecuteOptions {
    /// Skip cache lookup AND writeback. Default `false`.
    pub bypass_cache: bool,
    /// Cache policy for this query. Default
    /// `CachePolicy::TimeBound { ttl: 5s }`. It governs both the
    /// entry this query writes back and the entries it accepts: a
    /// `TimeBound { ttl }` query is not served a cached result older
    /// than `ttl` (see `CachedResult::is_fresh_for`).
    pub cache_policy: super::cache::CachePolicy,
}

/// The user-facing executor surface. Walks an
/// [`ExecutionPlan`] and produces rows.
///
/// Implementors ship with caching disabled by default;
/// [`LocalMeshQueryExecutor::with_cache`] and
/// [`super::federated::FederatedMeshQueryExecutor::with_cache`]
/// wire the Phase F LRU. The default `execute(plan)` is
/// equivalent to `execute_with(plan, ExecuteOptions::default())`
/// so existing call sites need no change.
#[async_trait]
pub trait MeshQueryExecutor: Send + Sync {
    /// Begin execution of `plan` with default
    /// [`ExecuteOptions`].
    ///
    /// Errors before stream construction (e.g. unresolved
    /// composite operator) surface synchronously; errors mid-
    /// stream surface as `Err` items in the stream.
    async fn execute(&self, plan: ExecutionPlan) -> Result<RunningQuery, MeshError> {
        self.execute_with(plan, ExecuteOptions::default()).await
    }

    /// Begin execution of `plan` with explicit options.
    /// Cache-aware implementors honour [`ExecuteOptions::bypass_cache`]
    /// and [`ExecuteOptions::cache_policy`]; cache-less ones
    /// silently ignore both.
    async fn execute_with(
        &self,
        plan: ExecutionPlan,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError>;
}

/// Single-node executor. Generic over a [`ChainReader`] so the
/// tests can drive it without needing a real RedEX file.
///
/// The executor optionally holds a Phase F result cache plus
/// a snapshot of the local capability index's mutation
/// version (read at lookup time). Without these hooks, the
/// executor still runs but caching is a no-op (matches the
/// trait's "implementors silently ignore options" contract).
pub struct LocalMeshQueryExecutor<R: ChainReader> {
    reader: Arc<R>,
    next_id: AtomicU64,
    cache: Option<Arc<dyn super::cache::ResultCache>>,
    /// Closure that reads the live capability-index version.
    /// Passed in at construction so the executor doesn't pull
    /// in `CapabilityIndex` as a hard dep (tests can mock).
    capability_version: Option<Arc<dyn Fn() -> u64 + Send + Sync>>,
    /// Working-memory budget for each exact aggregate (reduction,
    /// distinct): its materialized input, and separately its
    /// per-group state.
    /// [`AGGREGATE_MEMORY_BYTES`] outside tests.
    aggregate_memory_bytes: u64,
}

impl<R: ChainReader> LocalMeshQueryExecutor<R> {
    /// Construct a cache-less local executor. `execute_with`
    /// silently ignores [`ExecuteOptions::cache_policy`] and
    /// [`ExecuteOptions::bypass_cache`] in this mode.
    pub fn new(reader: Arc<R>) -> Self {
        Self {
            reader,
            next_id: AtomicU64::new(1),
            cache: None,
            capability_version: None,
            aggregate_memory_bytes: AGGREGATE_MEMORY_BYTES,
        }
    }

    /// Construct a cache-aware local executor. The
    /// `capability_version` closure is consulted at lookup
    /// time to build the cache key; a divergence between the
    /// stored entry's version and the live version is a
    /// pull-invalidation miss per the locked Phase F design.
    pub fn with_cache(
        reader: Arc<R>,
        cache: Arc<dyn super::cache::ResultCache>,
        capability_version: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> Self {
        Self {
            reader,
            next_id: AtomicU64::new(1),
            cache: Some(cache),
            capability_version: Some(capability_version),
            aggregate_memory_bytes: AGGREGATE_MEMORY_BYTES,
        }
    }

    /// Shrink the aggregate working-memory budget, so a test can
    /// cross it without allocating 256 MiB.
    #[cfg(test)]
    fn with_aggregate_memory_bytes(mut self, bytes: u64) -> Self {
        self.aggregate_memory_bytes = bytes;
        self
    }

    fn allocate_id(&self) -> QueryId {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }
}

#[async_trait]
impl<R: ChainReader + 'static> MeshQueryExecutor for LocalMeshQueryExecutor<R> {
    async fn execute_with(
        &self,
        plan: ExecutionPlan,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        // Cache fast path: try lookup; on hit, stream the
        // materialized rows. On miss, run the operator tree,
        // collect rows, write back (if applicable), then stream.
        if let (Some(cache), Some(version_fn), false) = (
            self.cache.as_ref(),
            self.capability_version.as_ref(),
            options.bypass_cache,
        ) {
            let version = version_fn();
            // Plans containing un-postcard-able nodes (Filter /
            // Discovered) yield `None` here; we bypass the
            // cache entirely rather than panic.
            if let Some(key) = super::cache::CacheKey::for_plan(&plan, version) {
                // An entry older than this request's own TTL is a
                // miss, however long its stored policy keeps it
                // (BUG_AUDIT_2026_11_14 MDB-07). The re-run below
                // replaces it.
                if let Some(cached) = cache
                    .get(&key)
                    .filter(|c| c.is_fresh_for(options.cache_policy))
                {
                    let handle = QueryHandle::new(self.allocate_id());
                    let rows = stream_from_vec(cached.rows, handle.clone());
                    return Ok(RunningQuery { handle, rows });
                }
                // Miss: execute + write back.
                let rows = collect_operator_rows(
                    &plan.root,
                    self.reader.as_ref(),
                    self.aggregate_memory_bytes,
                )?;
                cache.insert(
                    key,
                    super::cache::CachedResult::new(
                        rows.clone(),
                        std::time::Instant::now(),
                        options.cache_policy,
                    ),
                );
                let handle = QueryHandle::new(self.allocate_id());
                let stream = stream_from_vec(rows, handle.clone());
                return Ok(RunningQuery {
                    handle,
                    rows: stream,
                });
            }
            // Encode bypass — fall through to the no-cache
            // path below.
        }
        // Cache-less path (no cache wired, or bypass requested).
        let handle = QueryHandle::new(self.allocate_id());
        let rows = walk_operator(
            &plan.root,
            self.reader.clone(),
            handle.clone(),
            self.aggregate_memory_bytes,
        )?;
        Ok(RunningQuery { handle, rows })
    }
}

/// Walk one operator node and produce its row stream.
///
/// Atomic operators (`AtRead` / `BetweenRead` / `LatestRead`)
/// read through the [`ChainReader`] and emit rows synchronously
/// (the stream is a [`futures::stream::iter`] over the result).
/// Composite operators (`Filter`, etc.) are not yet wired and
/// surface [`MeshError::PlannerError`] synchronously so callers
/// see the misconfiguration up front.
fn walk_operator<R: ChainReader + 'static>(
    node: &OperatorNode,
    reader: Arc<R>,
    handle: QueryHandle,
    aggregate_budget: u64,
) -> Result<ResultStream, MeshError> {
    let rows = collect_operator_rows(node, reader.as_ref(), aggregate_budget)?;
    Ok(stream_from_vec(rows, handle))
}

/// Synchronously walk an [`OperatorNode`] and collect all rows
/// into a `Vec<ResultRow>`. Used by [`walk_operator`] (which
/// then wraps the vec in a cancellation-aware stream) and by
/// [`execute_hash_join`] (which materializes both sides for
/// hashing). Every operator the local executor handles for
/// Phase D-1 is finite + synchronous, so a single pass is
/// fine.
///
/// `aggregate_budget` bounds each exact aggregate's materialized
/// input and, separately, its per-group working state (see
/// [`AGGREGATE_MEMORY_BYTES`]). Count, sum and average fold their
/// input instead ([`for_each_input_row`]).
fn collect_operator_rows<R: ChainReader + ?Sized>(
    node: &OperatorNode,
    reader: &R,
    aggregate_budget: u64,
) -> Result<Vec<ResultRow>, MeshError> {
    match &node.operator {
        OperatorPlan::AtRead { origin, seq } => Ok(reader
            .read_one(*origin, *seq)
            .map(|payload| ResultRow {
                origin: *origin,
                seq: *seq,
                payload,
            })
            .into_iter()
            .collect()),
        OperatorPlan::BetweenRead { origin, start, end } => Ok(reader
            .read_range(*origin, *start, *end)
            .into_iter()
            .map(|(seq, payload)| ResultRow {
                origin: *origin,
                seq,
                payload,
            })
            .collect()),
        OperatorPlan::LatestRead { origin } => Ok(reader
            .latest_seq(*origin)
            .and_then(|tip| {
                reader.read_one(*origin, tip).map(|payload| ResultRow {
                    origin: *origin,
                    seq: tip,
                    payload,
                })
            })
            .into_iter()
            .collect()),
        OperatorPlan::LineageEmit { entries, .. } => Ok(entries
            .iter()
            .map(|entry| ResultRow {
                origin: entry.origin,
                seq: entry.tip_seq.unwrap_or(SeqNum(0)),
                payload: Vec::new(),
            })
            .collect()),
        OperatorPlan::HashJoin {
            left,
            right,
            key_mode,
            kind,
            strategy,
            ..
        } => execute_hash_join(
            left,
            right,
            key_mode,
            *kind,
            *strategy,
            reader,
            aggregate_budget,
        ),
        // Count, sum and average keep one accumulator per group, not
        // their input, so they fold rows as they are read and take no
        // input cap: a cap checked after the input exists would only
        // turn a cheap answer into an error (MDB-10 review).
        OperatorPlan::AggregateCount { input, group_by } => {
            let mut acc = CountAccumulator::new(group_by.as_ref());
            for_each_input_row(input, reader, aggregate_budget, &mut |row| {
                acc.push(&row);
                Ok(())
            })?;
            acc.finish()
        }
        OperatorPlan::AggregateNumeric {
            input,
            group_by,
            field_path,
            kind,
        } => {
            let mut acc = NumericAccumulator::new(group_by.as_ref(), field_path);
            for_each_input_row(input, reader, aggregate_budget, &mut |row| {
                acc.push(&row);
                Ok(())
            })?;
            acc.finish(*kind)
        }
        OperatorPlan::AggregateReduction {
            input,
            group_by,
            field_path,
            kind,
        } => {
            let rows = collect_aggregate_input(input, reader, aggregate_budget)?;
            execute_aggregate_reduction(
                &rows,
                group_by.as_ref(),
                field_path,
                *kind,
                aggregate_budget,
            )
        }
        OperatorPlan::AggregateDistinct {
            input,
            group_by,
            field_path,
        } => {
            let rows = collect_aggregate_input(input, reader, aggregate_budget)?;
            execute_aggregate_distinct(&rows, group_by.as_ref(), field_path, aggregate_budget)
        }
        OperatorPlan::Window { input, spec } => {
            let rows = collect_operator_rows(input, reader, aggregate_budget)?;
            execute_window(rows, spec)
        }
        OperatorPlan::Filter { input, predicate } => {
            let rows = collect_operator_rows(input, reader, aggregate_budget)?;
            execute_filter(rows, predicate)
        }
        OperatorPlan::NotYetImplemented { detail, .. } => Err(MeshError::PlannerError {
            detail: format!("operator not yet implemented: {detail}"),
        }),
    }
}

/// Feed `node`'s rows to `f` one at a time, without collecting
/// them into a `Vec<ResultRow>` where the operator allows it: a
/// range read hands each row on as it leaves the reader's output
/// (whose payloads are then freed one by one), and a filter passes
/// on only the rows its predicate admits. Every other operator is
/// collected first, as [`collect_operator_rows`] would.
///
/// The [`ChainReader`] returns a range as one `Vec`, so this does
/// not bound the read itself; it keeps a consumer that only folds
/// its input (count, sum, average) from holding a second copy.
fn for_each_input_row<R: ChainReader + ?Sized>(
    node: &OperatorNode,
    reader: &R,
    aggregate_budget: u64,
    f: &mut dyn FnMut(ResultRow) -> Result<(), MeshError>,
) -> Result<(), MeshError> {
    match &node.operator {
        OperatorPlan::BetweenRead { origin, start, end } => {
            for (seq, payload) in reader.read_range(*origin, *start, *end) {
                f(ResultRow {
                    origin: *origin,
                    seq,
                    payload,
                })?;
            }
            Ok(())
        }
        OperatorPlan::Filter { input, predicate } => {
            let predicate = decode_filter_predicate(predicate)?;
            for_each_input_row(input, reader, aggregate_budget, &mut |row| {
                if filter_admits(&predicate, &row) {
                    f(row)
                } else {
                    Ok(())
                }
            })
        }
        _ => {
            for row in collect_operator_rows(node, reader, aggregate_budget)? {
                f(row)?;
            }
            Ok(())
        }
    }
}

/// Materialize an exact aggregate's input (reduction, distinct),
/// refusing it once its approximate size passes `limit`: the local
/// mirror of the federated executor's drain cap, which already
/// bounds the input a federated aggregate pulls in
/// (BUG_AUDIT_2026_11_14 MDB-10).
///
/// The reader returns a range as one `Vec`, so the range itself is
/// allocated before this check runs; the check stops the aggregate
/// from building on an input past the bound. Count, sum and average
/// do not come through here: they fold their input row by row
/// ([`for_each_input_row`]) and hold only per-group state.
fn collect_aggregate_input<R: ChainReader + ?Sized>(
    input: &OperatorNode,
    reader: &R,
    limit: u64,
) -> Result<Vec<ResultRow>, MeshError> {
    let rows = collect_operator_rows(input, reader, limit)?;
    let mut used: u64 = 0;
    for row in &rows {
        used = used.saturating_add(approximate_row_bytes(row));
        if used > limit {
            return Err(MeshError::QueryBudgetExceeded {
                metric: super::error::BudgetMetric::MaxBytesScanned,
                used,
                limit,
            });
        }
    }
    Ok(rows)
}

/// Approximate in-memory size of one row: its payload plus a
/// generous 64 bytes for the fixed-shape header. The one measure
/// the aggregate input caps use, local and federated.
pub(super) fn approximate_row_bytes(row: &ResultRow) -> u64 {
    (row.payload.len() as u64).saturating_add(64)
}

/// Per-aggregate working-memory accountant: every allocation an
/// exact aggregate keeps (a group's entry, a value in a percentile
/// or min/max bag, a value in a distinct set) is charged before it
/// is made, and the aggregate fails with
/// [`MeshError::QueryBudgetExceeded`] instead of growing past
/// `limit` (BUG_AUDIT_2026_11_14 MDB-10).
struct WorkingMemory {
    used: u64,
    limit: u64,
}

impl WorkingMemory {
    /// Bytes charged for a group's entry, on top of its key.
    const GROUP_OVERHEAD: u64 = 64;
    /// Bytes charged for one distinct value, on top of its text.
    const DISTINCT_VALUE_OVERHEAD: u64 = 64;

    fn new(limit: u64) -> Self {
        Self { used: 0, limit }
    }

    fn charge(&mut self, bytes: u64) -> Result<(), MeshError> {
        let used = self.used.saturating_add(bytes);
        if used > self.limit {
            return Err(MeshError::QueryBudgetExceeded {
                metric: super::error::BudgetMetric::MaxBytesScanned,
                used,
                limit: self.limit,
            });
        }
        self.used = used;
        Ok(())
    }
}

/// Hash-join: build on `left`, probe with `right`, emit one
/// [`JoinedRowPayload`] per match (and per unmatched row for
/// outer kinds). Phase D-1 shipped `Inner`; Phase D-2 adds the
/// three outer variants. Memory is bounded by
/// [`HASH_JOIN_MEMORY_BYTES`]; the bound checks fire on the
/// build side (left for Inner/LeftOuter/FullOuter, right for
/// RightOuter).
fn execute_hash_join<R: ChainReader + ?Sized>(
    left: &OperatorNode,
    right: &OperatorNode,
    key_mode: &JoinKeyMode,
    kind: JoinKind,
    strategy: JoinStrategy,
    reader: &R,
    aggregate_budget: u64,
) -> Result<Vec<ResultRow>, MeshError> {
    let left_rows = collect_operator_rows(left, reader, aggregate_budget)?;
    let right_rows = collect_operator_rows(right, reader, aggregate_budget)?;
    join_rows(
        left_rows,
        right_rows,
        key_mode,
        kind,
        strategy,
        "broadcast-hash",
    )
}

/// Join two materialized inputs and encode each output pair as a
/// [`JoinedRowPayload`] row. The one join implementation: the local
/// executor and the federated executor both call it, so a preserved
/// outer side keeps its rows (missing key included) under every
/// strategy on both paths (BUG_AUDIT_2026_11_14 MDB-04: the federated
/// executor had its own copies of these loops, which dropped them).
///
/// `hash_label` names the strategy in a
/// [`MeshError::JoinMemoryExceeded`] from the hash build side.
pub(crate) fn join_rows(
    left_rows: Vec<ResultRow>,
    right_rows: Vec<ResultRow>,
    key_mode: &JoinKeyMode,
    kind: JoinKind,
    strategy: JoinStrategy,
    hash_label: &str,
) -> Result<Vec<ResultRow>, MeshError> {
    match (strategy, kind) {
        (JoinStrategy::HashBroadcast, JoinKind::Inner) => {
            hash_join_one_sided(left_rows, right_rows, key_mode, false, false, hash_label)
        }
        (JoinStrategy::HashBroadcast, JoinKind::LeftOuter) => {
            hash_join_one_sided(left_rows, right_rows, key_mode, true, false, hash_label)
        }
        // RightOuter is symmetric: swap sides, build on right,
        // probe with left, and swap labels back when encoding.
        (JoinStrategy::HashBroadcast, JoinKind::RightOuter) => {
            hash_join_one_sided(right_rows, left_rows, key_mode, true, true, hash_label)
        }
        (JoinStrategy::HashBroadcast, JoinKind::FullOuter) => {
            hash_join_full_outer(left_rows, right_rows, key_mode, hash_label)
        }
        (JoinStrategy::SortMerge, k) => sort_merge_join(left_rows, right_rows, key_mode, k),
    }
}

/// Hash-join body. Builds on `build_rows`, probes with
/// `probe_rows`. `emit_unmatched_build` controls whether build-
/// side rows that never matched are emitted with the other side
/// `None` (i.e. LeftOuter / RightOuter behavior). `swap` flips
/// the (left, right) labelling in the emitted
/// [`JoinedRowPayload`] — used by RightOuter so that even after
/// "swap roles", callers see `right` as the canonical right.
fn hash_join_one_sided(
    build_rows: Vec<ResultRow>,
    probe_rows: Vec<ResultRow>,
    key_mode: &JoinKeyMode,
    emit_unmatched_build: bool,
    swap: bool,
    hash_label: &str,
) -> Result<Vec<ResultRow>, MeshError> {
    // Extract each build row's join key exactly ONCE. Keyed rows go
    // into the probe table; for OUTER joins (build = the *preserved*
    // side) a row with no extractable key (NULL/non-scalar — matches
    // nothing) is routed aside so it can still be emitted unmatched
    // (right=None / left=None), mirroring `hash_join_full_outer`. For
    // INNER joins such rows can never match and are dropped here.
    // (Pre-fix this partitioned by calling `try_encode_join_key` and
    // then `build_hash_join_table` re-extracted the same key — double
    // key extraction / JSON parsing on every build row.)
    let mut keyed_build: Vec<(Vec<u8>, ResultRow)> = Vec::with_capacity(build_rows.len());
    let mut no_key_build_rows: Vec<ResultRow> = Vec::new();
    for row in build_rows {
        match try_encode_join_key(&row, key_mode) {
            Some(key) => keyed_build.push((key, row)),
            None if emit_unmatched_build => no_key_build_rows.push(row),
            None => {}
        }
    }
    let mut build = build_hash_join_table_from_keyed(keyed_build, hash_label)?;

    let mut out = Vec::new();
    for p in probe_rows {
        let Some(key) = try_encode_join_key(&p, key_mode) else {
            continue;
        };
        if let Some(entries) = build.get_mut(&key) {
            for (b, matched) in entries.iter_mut() {
                *matched = true;
                let (left, right) = if swap {
                    (Some(p.clone()), Some(b.clone()))
                } else {
                    (Some(b.clone()), Some(p.clone()))
                };
                out.push(encode_joined_row(left, right)?);
            }
        }
    }
    if emit_unmatched_build {
        for entries in build.into_values() {
            for (b, matched) in entries {
                if !matched {
                    let (left, right) = if swap {
                        (None, Some(b))
                    } else {
                        (Some(b), None)
                    };
                    out.push(encode_joined_row(left, right)?);
                }
            }
        }
        // No-key preserved-side rows: never matched, always emitted.
        for b in no_key_build_rows {
            let (left, right) = if swap {
                (None, Some(b))
            } else {
                (Some(b), None)
            };
            out.push(encode_joined_row(left, right)?);
        }
    }
    Ok(out)
}

/// Full-outer hash-join: emits matched pairs + unmatched rows
/// from both sides, a row with no extractable key included on
/// either side.
fn hash_join_full_outer(
    left_rows: Vec<ResultRow>,
    right_rows: Vec<ResultRow>,
    key_mode: &JoinKeyMode,
    hash_label: &str,
) -> Result<Vec<ResultRow>, MeshError> {
    // A right row with no key matches nothing, but full outer
    // preserves the right side, so it is carried aside and emitted
    // unmatched rather than dropped by the table build
    // (BUG_AUDIT_2026_11_14 MDB-04).
    let mut keyed_right: Vec<(Vec<u8>, ResultRow)> = Vec::with_capacity(right_rows.len());
    let mut no_key_right_rows: Vec<ResultRow> = Vec::new();
    for row in right_rows {
        match try_encode_join_key(&row, key_mode) {
            Some(key) => keyed_right.push((key, row)),
            None => no_key_right_rows.push(row),
        }
    }
    let mut right_map = build_hash_join_table_from_keyed(keyed_right, hash_label)?;

    let mut out = Vec::new();
    for l in left_rows {
        let Some(key) = try_encode_join_key(&l, key_mode) else {
            // No key extractable — emit as an unmatched left
            // (it can't match anything, but full-outer says
            // every left row is represented).
            out.push(encode_joined_row(Some(l), None)?);
            continue;
        };
        match right_map.get_mut(&key) {
            Some(entries) => {
                for (r, matched) in entries.iter_mut() {
                    *matched = true;
                    out.push(encode_joined_row(Some(l.clone()), Some(r.clone()))?);
                }
            }
            None => {
                out.push(encode_joined_row(Some(l), None)?);
            }
        }
    }
    for entries in right_map.into_values() {
        for (r, matched) in entries {
            if !matched {
                out.push(encode_joined_row(None, Some(r))?);
            }
        }
    }
    for r in no_key_right_rows {
        out.push(encode_joined_row(None, Some(r))?);
    }
    Ok(out)
}

/// Phase E-2 row filter. Decodes the [`PredicateWire`] back to
/// a typed `Predicate`, builds a synthetic per-row view via
/// [`super::row::synthetic_row_view`], and evaluates the
/// predicate against each row's view. Rows whose evaluation
/// returns `true` pass through unchanged.
fn execute_filter(
    rows: Vec<ResultRow>,
    wire: &crate::adapter::net::behavior::predicate::PredicateWire,
) -> Result<Vec<ResultRow>, MeshError> {
    let predicate = decode_filter_predicate(wire)?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if filter_admits(&predicate, &row) {
            out.push(row);
        }
    }
    Ok(out)
}

/// Rebuild a `Filter` operator's typed predicate from its wire form.
fn decode_filter_predicate(
    wire: &crate::adapter::net::behavior::predicate::PredicateWire,
) -> Result<crate::adapter::net::behavior::predicate::Predicate, MeshError> {
    wire.clone()
        .into_predicate()
        .map_err(|e| MeshError::PlannerError {
            detail: format!("Filter predicate rebuild failed: {e:?}"),
        })
}

/// Whether `predicate` admits `row`, evaluated against the row's
/// synthetic view.
fn filter_admits(
    predicate: &crate::adapter::net::behavior::predicate::Predicate,
    row: &ResultRow,
) -> bool {
    use crate::adapter::net::behavior::predicate::EvalContext;

    let (tags, metadata) = super::row::synthetic_row_view(row);
    predicate.evaluate(&EvalContext::new(&tags, &metadata))
}

/// Phase E-1 count aggregate, fed one row at a time. Groups rows
/// by the row-intrinsic key (or a single bucket when `group_by` is
/// `None`), then emits one sentinel row per group whose `payload`
/// is a postcard-encoded [`AggregateRowPayload`]. It holds only a
/// count per group, never the rows.
///
/// Ordering: ungrouped emits exactly one row. Grouped emits
/// rows in deterministic order (lex on the encoded group key)
/// so the cache-key contract from locked decision #4 holds.
struct CountAccumulator<'a> {
    group_by: Option<&'a JoinKeyMode>,
    /// Ungrouped total.
    total: u64,
    /// BTreeMap so iteration order is deterministic (lex on
    /// encoded key bytes). Per-group count accumulates as u64,
    /// saturating to guard against pathological row counts.
    counts: std::collections::BTreeMap<Vec<u8>, (GroupKey, u64)>,
}

impl<'a> CountAccumulator<'a> {
    fn new(group_by: Option<&'a JoinKeyMode>) -> Self {
        Self {
            group_by,
            total: 0,
            counts: std::collections::BTreeMap::new(),
        }
    }

    fn push(&mut self, row: &ResultRow) {
        match self.group_by {
            None => self.total = self.total.saturating_add(1),
            Some(mode) => {
                let Some(key_bytes) = try_encode_join_key(row, mode) else {
                    return;
                };
                let entry = self
                    .counts
                    .entry(key_bytes)
                    .or_insert_with(|| (group_key_for(row, mode), 0));
                entry.1 = entry.1.saturating_add(1);
            }
        }
    }

    fn finish(self) -> Result<Vec<ResultRow>, MeshError> {
        if self.group_by.is_none() {
            let payload = encode_aggregate_payload(None, AggregateValue::Count(self.total))?;
            return Ok(vec![ResultRow {
                origin: 0,
                seq: SeqNum(0),
                payload,
            }]);
        }
        let mut out = Vec::with_capacity(self.counts.len());
        for (_, (group, count)) in self.counts {
            let payload = encode_aggregate_payload(Some(group), AggregateValue::Count(count))?;
            out.push(ResultRow {
                origin: 0,
                seq: SeqNum(0),
                payload,
            });
        }
        Ok(out)
    }
}

/// [`CountAccumulator`] over an in-memory row slice.
#[cfg(test)]
fn execute_aggregate_count(
    rows: &[ResultRow],
    group_by: Option<&JoinKeyMode>,
) -> Result<Vec<ResultRow>, MeshError> {
    let mut acc = CountAccumulator::new(group_by);
    for row in rows {
        acc.push(row);
    }
    acc.finish()
}

/// Phase E-3 numeric aggregate (Sum / Avg), fed one row at a time,
/// extracting the field at `field_path` per row. It holds only a
/// sum and a count per group, never the rows.
///
/// Rows whose field is missing / non-coercible are skipped
/// silently — they neither contribute to the numerator nor the
/// denominator. An ungrouped query over zero rows yields one
/// row carrying `Sum(0.0)` or `Avg(None)` respectively.
struct NumericAccumulator<'a> {
    group_by: Option<&'a JoinKeyMode>,
    field_path: &'a str,
    /// Per-group accumulator: (sum, count_of_numeric_rows).
    acc: std::collections::BTreeMap<Vec<u8>, (Option<GroupKey>, f64, u64)>,
}

impl<'a> NumericAccumulator<'a> {
    fn new(group_by: Option<&'a JoinKeyMode>, field_path: &'a str) -> Self {
        Self {
            group_by,
            field_path,
            acc: std::collections::BTreeMap::new(),
        }
    }

    fn push(&mut self, row: &ResultRow) {
        let Some(value) = super::row::extract_numeric(row, self.field_path) else {
            return;
        };
        let (key_bytes, group) = match self.group_by {
            None => (Vec::new(), None),
            Some(mode) => {
                let Some(bytes) = try_encode_join_key(row, mode) else {
                    return;
                };
                (bytes, Some(group_key_for(row, mode)))
            }
        };
        let entry = self.acc.entry(key_bytes).or_insert((group, 0.0, 0));
        entry.1 += value;
        entry.2 = entry.2.saturating_add(1);
    }

    fn finish(self, kind: NumericAggregateKind) -> Result<Vec<ResultRow>, MeshError> {
        let value_of = |sum: f64, count: u64| match kind {
            NumericAggregateKind::Sum => AggregateValue::Sum(sum),
            NumericAggregateKind::Avg => {
                if count == 0 {
                    AggregateValue::Avg(None)
                } else {
                    AggregateValue::Avg(Some(sum / count as f64))
                }
            }
        };

        // Ungrouped queries always emit exactly one row, even on
        // empty input. Grouped queries skip empty buckets.
        if self.group_by.is_none() {
            let (sum, count) = self
                .acc
                .get(&Vec::<u8>::new())
                .map(|(_, s, c)| (*s, *c))
                .unwrap_or((0.0, 0));
            let payload = encode_aggregate_payload(None, value_of(sum, count))?;
            return Ok(vec![ResultRow {
                origin: 0,
                seq: SeqNum(0),
                payload,
            }]);
        }

        let mut out = Vec::with_capacity(self.acc.len());
        for (_, (group, sum, count)) in self.acc {
            let payload = encode_aggregate_payload(group, value_of(sum, count))?;
            out.push(ResultRow {
                origin: 0,
                seq: SeqNum(0),
                payload,
            });
        }
        Ok(out)
    }
}

/// Phase E-4 reduction aggregate (Min / Max / nearest-rank
/// percentile). Collects every per-row numeric value into the
/// group's bag, then reduces. `Percentile` sorts the bag using
/// `total_cmp` (NaN-safe) and picks the `floor(p * (n-1))`th
/// element.
///
/// The bags are charged against `memory_limit` before they grow
/// (8 bytes a value, plus each group's entry), so a large input
/// fails with [`MeshError::QueryBudgetExceeded`] rather than
/// allocating without bound.
pub(super) fn execute_aggregate_reduction(
    rows: &[ResultRow],
    group_by: Option<&JoinKeyMode>,
    field_path: &str,
    kind: NumericReductionKind,
    memory_limit: u64,
) -> Result<Vec<ResultRow>, MeshError> {
    use std::collections::BTreeMap;

    let mut memory = WorkingMemory::new(memory_limit);
    let mut acc: BTreeMap<Vec<u8>, (Option<GroupKey>, Vec<f64>)> = BTreeMap::new();
    for row in rows {
        let Some(value) = super::row::extract_numeric(row, field_path) else {
            continue;
        };
        let (key_bytes, group) = match group_by {
            None => (Vec::new(), None),
            Some(mode) => {
                let Some(bytes) = try_encode_join_key(row, mode) else {
                    continue;
                };
                (bytes, Some(group_key_for(row, mode)))
            }
        };
        if !acc.contains_key(&key_bytes) {
            memory.charge(key_bytes.len() as u64 + WorkingMemory::GROUP_OVERHEAD)?;
        }
        memory.charge(std::mem::size_of::<f64>() as u64)?;
        acc.entry(key_bytes)
            .or_insert((group, Vec::new()))
            .1
            .push(value);
    }

    let reduce = |values: &mut [f64]| -> Option<f64> {
        if values.is_empty() {
            return None;
        }
        match kind {
            NumericReductionKind::Min => values.iter().copied().reduce(f64::min),
            NumericReductionKind::Max => values.iter().copied().reduce(f64::max),
            NumericReductionKind::Percentile { p } => {
                values.sort_by(|a, b| a.total_cmp(b));
                let idx = ((p.clamp(0.0, 1.0)) * (values.len() as f64 - 1.0)).floor() as usize;
                values.get(idx).copied()
            }
        }
    };

    let mk_value = |reduced: Option<f64>| match kind {
        NumericReductionKind::Min => AggregateValue::Min(reduced),
        NumericReductionKind::Max => AggregateValue::Max(reduced),
        NumericReductionKind::Percentile { .. } => AggregateValue::Percentile(reduced),
    };

    if group_by.is_none() {
        let value = acc
            .get_mut(&Vec::<u8>::new())
            .map(|(_, vs)| reduce(vs))
            .unwrap_or(None);
        let payload = encode_aggregate_payload(None, mk_value(value))?;
        return Ok(vec![ResultRow {
            origin: 0,
            seq: SeqNum(0),
            payload,
        }]);
    }
    let mut out = Vec::with_capacity(acc.len());
    for (_, (group, mut values)) in acc {
        let payload = encode_aggregate_payload(group, mk_value(reduce(&mut values)))?;
        out.push(ResultRow {
            origin: 0,
            seq: SeqNum(0),
            payload,
        });
    }
    Ok(out)
}

/// Phase E-4 exact distinct count over the canonical string
/// projection of `field_path`. Each group accumulates a
/// `BTreeSet<String>` of projections.
///
/// Each new group and each new distinct value is charged against
/// `memory_limit` before it is stored, so a high-cardinality input
/// fails with [`MeshError::QueryBudgetExceeded`] rather than
/// allocating without bound.
pub(super) fn execute_aggregate_distinct(
    rows: &[ResultRow],
    group_by: Option<&JoinKeyMode>,
    field_path: &str,
    memory_limit: u64,
) -> Result<Vec<ResultRow>, MeshError> {
    use std::collections::{BTreeMap, BTreeSet};

    let mut memory = WorkingMemory::new(memory_limit);
    let mut acc: BTreeMap<Vec<u8>, (Option<GroupKey>, BTreeSet<String>)> = BTreeMap::new();
    for row in rows {
        let Some(value) = super::row::extract_string_projection(row, field_path) else {
            continue;
        };
        let (key_bytes, group) = match group_by {
            None => (Vec::new(), None),
            Some(mode) => {
                let Some(bytes) = try_encode_join_key(row, mode) else {
                    continue;
                };
                (bytes, Some(group_key_for(row, mode)))
            }
        };
        if !acc.contains_key(&key_bytes) {
            memory.charge(key_bytes.len() as u64 + WorkingMemory::GROUP_OVERHEAD)?;
        }
        let set = &mut acc.entry(key_bytes).or_insert((group, BTreeSet::new())).1;
        if !set.contains(&value) {
            memory.charge(value.len() as u64 + WorkingMemory::DISTINCT_VALUE_OVERHEAD)?;
            set.insert(value);
        }
    }

    if group_by.is_none() {
        let count = acc
            .get(&Vec::<u8>::new())
            .map(|(_, s)| s.len() as u64)
            .unwrap_or(0);
        let payload = encode_aggregate_payload(None, AggregateValue::DistinctCount(count))?;
        return Ok(vec![ResultRow {
            origin: 0,
            seq: SeqNum(0),
            payload,
        }]);
    }
    let mut out = Vec::with_capacity(acc.len());
    for (_, (group, set)) in acc {
        let payload =
            encode_aggregate_payload(group, AggregateValue::DistinctCount(set.len() as u64))?;
        out.push(ResultRow {
            origin: 0,
            seq: SeqNum(0),
            payload,
        });
    }
    Ok(out)
}

/// Phase E-5 tumbling-on-seq window. Groups `rows` by seq /
/// size, emits one sentinel [`ResultRow`] per non-empty
/// bucket whose payload is a postcard-encoded
/// [`WindowBoundary`]. The sentinel row's `seq` carries the
/// bucket's start so an outer `OrderBy` can sort buckets
/// without decoding payloads.
pub(super) fn execute_window(
    rows: Vec<ResultRow>,
    spec: &WindowSpec,
) -> Result<Vec<ResultRow>, MeshError> {
    use std::collections::BTreeMap;

    let size = match spec {
        WindowSpec::TumblingSeq { size } => *size,
    };
    if size == 0 {
        return Err(MeshError::PlannerError {
            detail: "Window size must be >= 1".to_string(),
        });
    }
    // No upper-bound check on `size` beyond the size == 0 guard.
    // A prior commit rejected `size > u64::MAX / 2` on the theory
    // that adjacent buckets' saturating boundaries would collide
    // — that's true only for bucket indices unreachable from any
    // u64 seq. The populated buckets `seq / size` for `seq ∈
    // [0, u64::MAX]` always have distinguishable `(start, end)`
    // tuples regardless of `size`, because at most two such
    // buckets land for any size > u64::MAX / 2 (bucket 0 and
    // bucket 1) and their bounds never collapse. Rejecting the
    // size made legitimately-large window specs unusable for
    // dataset shapes that span the seq range.
    let mut buckets: BTreeMap<u64, Vec<ResultRow>> = BTreeMap::new();
    for row in rows {
        let bucket = row.seq.0 / size;
        buckets.entry(bucket).or_default().push(row);
    }

    let mut out = Vec::with_capacity(buckets.len());
    for (bucket, mut bucket_rows) in buckets {
        // Within-bucket order: by seq, then by origin
        // (deterministic for the cache-key contract).
        bucket_rows.sort_by_key(|r| (r.seq, r.origin));
        let start = bucket.saturating_mul(size);
        let end = start.saturating_add(size);
        let boundary = WindowBoundary {
            start: SeqNum(start),
            end: SeqNum(end),
            rows: bucket_rows,
        };
        let payload = postcard::to_allocvec(&boundary).map_err(|e| MeshError::ExecutorError {
            node: 0,
            detail: format!("encode WindowBoundary: {e}"),
        })?;
        out.push(ResultRow {
            origin: 0,
            seq: SeqNum(start),
            payload,
        });
    }
    Ok(out)
}

/// Build the [`GroupKey`] identifier matching `mode` from a
/// row. Shared between the three group-by-aware aggregate
/// helpers. For `JoinKeyMode::Field` group_by is not supported
/// (payload-keyed grouping needs a `GroupKey::Field` variant);
/// the planner's `group_by_mode` rejects payload paths, so
/// reaching this branch is a planner bug.
fn group_key_for(row: &ResultRow, mode: &JoinKeyMode) -> GroupKey {
    match mode {
        JoinKeyMode::Origin => GroupKey::Origin(row.origin),
        JoinKeyMode::Seq => GroupKey::Seq(row.seq),
        JoinKeyMode::OriginSeq => GroupKey::OriginSeq {
            origin: row.origin,
            seq: row.seq,
        },
        JoinKeyMode::Field(path) => {
            // The planner rejects payload-keyed group_by today
            // (no GroupKey::Field variant). A future path that
            // emits this would silently collapse every row into
            // a per-origin bucket — fail fast instead.
            unreachable!(
                "JoinKeyMode::Field({path:?}) reached group_key_for; payload-keyed group_by is not supported"
            )
        }
    }
}

/// Wrap `group` + `value` in an [`AggregateRowPayload`] and
/// postcard-encode it.
fn encode_aggregate_payload(
    group: Option<GroupKey>,
    value: AggregateValue,
) -> Result<Vec<u8>, MeshError> {
    postcard::to_allocvec(&AggregateRowPayload { group, value }).map_err(|e| {
        MeshError::ExecutorError {
            node: 0,
            detail: format!("encode AggregateRowPayload: {e}"),
        }
    })
}

/// Wrap `(left, right)` in a [`JoinedRowPayload`], postcard-
/// encode it, and pack into a sentinel [`ResultRow`].
fn encode_joined_row(
    left: Option<ResultRow>,
    right: Option<ResultRow>,
) -> Result<ResultRow, MeshError> {
    let payload = postcard::to_allocvec(&JoinedRowPayload { left, right }).map_err(|e| {
        MeshError::ExecutorError {
            node: 0,
            detail: format!("encode JoinedRowPayload: {e}"),
        }
    })?;
    Ok(ResultRow {
        origin: 0,
        seq: SeqNum(0),
        payload,
    })
}

/// Phase D-1 hash-join memory bound. Per-query, build-side.
/// Tunable in Phase D-2 once a consumer drives the value.
pub const HASH_JOIN_MEMORY_BYTES: u64 = 256 * 1024 * 1024;

/// Working-memory budget of one aggregate, per query. It bounds two
/// things separately: the input an exact aggregate (reduction,
/// distinct) materializes locally, and the per-group state it keeps
/// across all its groups (percentile and min/max value bags,
/// exact-distinct sets). Past either, the query fails with
/// [`MeshError::QueryBudgetExceeded`] (metric `MaxBytesScanned`).
/// The federated drain caps every aggregate's drained input at the
/// same figure. A local count, sum or average is not capped: it
/// folds its input as it is read and keeps one accumulator per
/// group. The same 256 MiB as [`HASH_JOIN_MEMORY_BYTES`].
pub const AGGREGATE_MEMORY_BYTES: u64 = 256 * 1024 * 1024;

/// Hash-join probe table: key bytes → list of (row, matched-flag).
/// The bool tracks whether the row has been matched by any probe
/// — used by outer-join paths to emit unmatched-build rows.
pub(crate) type HashJoinTable = std::collections::HashMap<Vec<u8>, Vec<(ResultRow, bool)>>;

/// Build the hash-join probe table from rows whose join key has
/// ALREADY been extracted. The caller extracts each key first so a
/// row with no key can be routed aside: an outer join still emits it
/// on its preserved side, an inner join drops it.
///
/// Encapsulates:
/// - per-row approximate-byte accounting against
///   [`HASH_JOIN_MEMORY_BYTES`],
/// - the `Vec<(ResultRow, bool)>` shape carrying the
///   "already matched" flag used by outer joins.
///
/// `strategy_label` flows into [`MeshError::JoinMemoryExceeded`]
/// so the diagnostic identifies the caller (broadcast-hash vs
/// broadcast-hash-federated).
fn build_hash_join_table_from_keyed(
    keyed: Vec<(Vec<u8>, ResultRow)>,
    strategy_label: &str,
) -> Result<HashJoinTable, MeshError> {
    let mut build_bytes: u64 = 0;
    let mut table: HashJoinTable = HashJoinTable::new();
    for (key, row) in keyed {
        let approx = (row.payload.len() + key.len() + 64) as u64;
        build_bytes = build_bytes.saturating_add(approx);
        if build_bytes > HASH_JOIN_MEMORY_BYTES {
            return Err(MeshError::JoinMemoryExceeded {
                strategy: strategy_label.to_string(),
                threshold_bytes: HASH_JOIN_MEMORY_BYTES,
            });
        }
        table.entry(key).or_default().push((row, false));
    }
    Ok(table)
}

/// Try to extract the join key from a [`ResultRow`] under the
/// given mode. `None` when `JoinKeyMode::Field` resolves to a
/// missing key, an explicit JSON `null`, or a non-JSON payload: a
/// NULL key matches nothing, not even another NULL
/// (BUG_AUDIT_2026_11_14 MDB-05). Row-intrinsic modes never fail.
///
/// The federated executor calls this same function, so local and
/// federated keys are byte-identical.
///
/// `JoinKeyMode::Field("origin")` / `Field("seq")` /
/// `Field("origin,seq")` canonicalize to the matching
/// row-intrinsic encoding (8 raw LE bytes, not the 16-char
/// hex string). The planner already rewrites `Field("origin")`
/// to `JoinKeyMode::Origin` (and likewise for the others), so
/// no real query hits this — but the divergence used to be a
/// footgun: a hand-rolled `OperatorPlan` in tests or a future
/// planner path that emitted `Field("origin")` directly would
/// produce a probe table whose keys didn't cross-correlate
/// with a sibling `JoinKeyMode::Origin` table.
pub(super) fn try_encode_join_key(row: &ResultRow, mode: &JoinKeyMode) -> Option<Vec<u8>> {
    match mode {
        JoinKeyMode::Origin => Some(row.origin.to_le_bytes().to_vec()),
        JoinKeyMode::Seq => Some(row.seq.0.to_le_bytes().to_vec()),
        JoinKeyMode::OriginSeq => {
            let mut v = Vec::with_capacity(16);
            v.extend_from_slice(&row.origin.to_le_bytes());
            v.extend_from_slice(&row.seq.0.to_le_bytes());
            Some(v)
        }
        JoinKeyMode::Field(path) => match path.as_str() {
            "origin" => Some(row.origin.to_le_bytes().to_vec()),
            "seq" => Some(row.seq.0.to_le_bytes().to_vec()),
            "origin,seq" => {
                let mut v = Vec::with_capacity(16);
                v.extend_from_slice(&row.origin.to_le_bytes());
                v.extend_from_slice(&row.seq.0.to_le_bytes());
                Some(v)
            }
            _ => super::row::extract_join_key_projection(row, path).map(String::into_bytes),
        },
    }
}

/// Phase D-2 sort-merge join. Sorts both sides on the encoded
/// key, then two-pointer walks to emit matched pairs +
/// (optionally) unmatched rows for outer joins.
///
/// Memory: bounded by the inputs (no hash table). Useful when
/// either side is large enough that the broadcast-hash bound
/// would trip; the planner picks between strategies, the
/// caller can override via the explicit operator.
fn sort_merge_join(
    left_rows: Vec<ResultRow>,
    right_rows: Vec<ResultRow>,
    key_mode: &JoinKeyMode,
    kind: JoinKind,
) -> Result<Vec<ResultRow>, MeshError> {
    let emit_left_unmatched = matches!(kind, JoinKind::LeftOuter | JoinKind::FullOuter);
    let emit_right_unmatched = matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter);

    // No-key rows can never *match* (a NULL/non-scalar join key
    // matches nothing), so they're excluded from the two-pointer
    // merge. But on a preserved (outer) side they must still be
    // emitted unmatched — mirroring `hash_join_full_outer`. Carry
    // them aside instead of dropping them in the `filter_map`.
    let mut left: Vec<(Vec<u8>, ResultRow)> = Vec::with_capacity(left_rows.len());
    let mut left_no_key: Vec<ResultRow> = Vec::new();
    for r in left_rows {
        match try_encode_join_key(&r, key_mode) {
            Some(k) => left.push((k, r)),
            None => left_no_key.push(r),
        }
    }
    let mut right: Vec<(Vec<u8>, ResultRow)> = Vec::with_capacity(right_rows.len());
    let mut right_no_key: Vec<ResultRow> = Vec::new();
    for r in right_rows {
        match try_encode_join_key(&r, key_mode) {
            Some(k) => right.push((k, r)),
            None => right_no_key.push(r),
        }
    }
    left.sort_by(|a, b| a.0.cmp(&b.0));
    right.sort_by(|a, b| a.0.cmp(&b.0));

    let mut out = Vec::new();
    let (mut li, mut ri) = (0usize, 0usize);
    while li < left.len() && ri < right.len() {
        match left[li].0.cmp(&right[ri].0) {
            std::cmp::Ordering::Less => {
                if emit_left_unmatched {
                    out.push(encode_joined_row(Some(left[li].1.clone()), None)?);
                }
                li += 1;
            }
            std::cmp::Ordering::Greater => {
                if emit_right_unmatched {
                    out.push(encode_joined_row(None, Some(right[ri].1.clone()))?);
                }
                ri += 1;
            }
            std::cmp::Ordering::Equal => {
                // Find runs of equal keys on each side, emit
                // the Cartesian product.
                let key = left[li].0.clone();
                let mut lj = li;
                while lj < left.len() && left[lj].0 == key {
                    lj += 1;
                }
                let mut rj = ri;
                while rj < right.len() && right[rj].0 == key {
                    rj += 1;
                }
                for l in &left[li..lj] {
                    for r in &right[ri..rj] {
                        out.push(encode_joined_row(Some(l.1.clone()), Some(r.1.clone()))?);
                    }
                }
                li = lj;
                ri = rj;
            }
        }
    }
    if emit_left_unmatched {
        for (_, l) in &left[li..] {
            out.push(encode_joined_row(Some(l.clone()), None)?);
        }
        // Left-side no-key rows: never matched, always emitted.
        for l in left_no_key {
            out.push(encode_joined_row(Some(l), None)?);
        }
    }
    if emit_right_unmatched {
        for (_, r) in &right[ri..] {
            out.push(encode_joined_row(None, Some(r.clone()))?);
        }
        // Right-side no-key rows: never matched, always emitted.
        for r in right_no_key {
            out.push(encode_joined_row(None, Some(r))?);
        }
    }
    Ok(out)
}

/// Wrap a finite `Vec<ResultRow>` in a `ResultStream` that
/// honours the cancellation flag: each yielded row checks the
/// handle's cancel bit and short-circuits with
/// [`MeshError::QueryCancelled`] if it has been flipped.
fn stream_from_vec(rows: Vec<ResultRow>, handle: QueryHandle) -> ResultStream {
    let iter = rows.into_iter();
    let stream = futures::stream::iter(iter).map(move |row| {
        if handle.is_cancelled() {
            Err(MeshError::QueryCancelled)
        } else {
            Ok(row)
        }
    });
    Box::pin(stream)
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::disallowed_methods,
        reason = "test code legitimately uses std::sync::{Mutex,RwLock} for SUT setup; tests have no real poison concern"
    )]
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use futures::StreamExt;

    use super::*;
    use crate::adapter::net::behavior::meshdb::planner::{CostEstimate, ExecutionPlan};

    /// Test-only `ChainReader` backed by a `BTreeMap<u64,
    /// BTreeMap<SeqNum, Vec<u8>>>`. Keeps tests hermetic.
    #[derive(Default)]
    struct InMemoryChainReader {
        chains: Mutex<BTreeMap<u64, BTreeMap<SeqNum, Vec<u8>>>>,
    }

    impl InMemoryChainReader {
        fn append(&self, origin: u64, seq: SeqNum, payload: Vec<u8>) {
            self.chains
                .lock()
                .unwrap()
                .entry(origin)
                .or_default()
                .insert(seq, payload);
        }
    }

    impl ChainReader for InMemoryChainReader {
        fn read_one(&self, origin: u64, seq: SeqNum) -> Option<Vec<u8>> {
            self.chains.lock().unwrap().get(&origin)?.get(&seq).cloned()
        }

        fn read_range(&self, origin: u64, start: SeqNum, end: SeqNum) -> Vec<(SeqNum, Vec<u8>)> {
            self.chains
                .lock()
                .unwrap()
                .get(&origin)
                .map(|chain| {
                    chain
                        .range(start..end)
                        .map(|(s, p)| (*s, p.clone()))
                        .collect()
                })
                .unwrap_or_default()
        }

        fn latest_seq(&self, origin: u64) -> Option<SeqNum> {
            self.chains
                .lock()
                .unwrap()
                .get(&origin)?
                .keys()
                .next_back()
                .copied()
        }
    }

    fn atomic_plan(op: OperatorPlan) -> ExecutionPlan {
        ExecutionPlan {
            root: OperatorNode {
                operator: op,
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        }
    }

    async fn collect_rows(rows: ResultStream) -> Vec<Result<ResultRow, MeshError>> {
        rows.collect::<Vec<_>>().await
    }

    #[tokio::test]
    async fn cache_hit_serves_cached_rows_without_calling_reader() {
        use super::super::cache::{LruResultCache, ResultCache};
        use std::sync::atomic::{AtomicU64, Ordering as AOrdering};

        // Reader that counts reads — a cache hit should never
        // touch it.
        struct CountingReader {
            inner: InMemoryChainReader,
            reads: AtomicU64,
        }
        impl ChainReader for CountingReader {
            fn read_one(&self, origin: u64, seq: SeqNum) -> Option<Vec<u8>> {
                self.reads.fetch_add(1, AOrdering::Relaxed);
                self.inner.read_one(origin, seq)
            }
            fn read_range(&self, o: u64, s: SeqNum, e: SeqNum) -> Vec<(SeqNum, Vec<u8>)> {
                self.reads.fetch_add(1, AOrdering::Relaxed);
                self.inner.read_range(o, s, e)
            }
            fn latest_seq(&self, o: u64) -> Option<SeqNum> {
                self.reads.fetch_add(1, AOrdering::Relaxed);
                self.inner.latest_seq(o)
            }
        }

        let inner = InMemoryChainReader::default();
        inner.append(0xAA, SeqNum(1), b"v".to_vec());
        let reader = Arc::new(CountingReader {
            inner,
            reads: AtomicU64::new(0),
        });

        let cache: Arc<dyn ResultCache> = Arc::new(LruResultCache::default());
        let version = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let v = version.clone();
        let version_fn: Arc<dyn Fn() -> u64 + Send + Sync> =
            Arc::new(move || v.load(AOrdering::Acquire));
        let executor =
            LocalMeshQueryExecutor::with_cache(reader.clone(), cache.clone(), version_fn);

        let plan = atomic_plan(OperatorPlan::AtRead {
            origin: 0xAA,
            seq: SeqNum(1),
        });

        // First execute: miss. Reader gets called.
        let _ = collect_rows(executor.execute(plan.clone()).await.unwrap().rows).await;
        let first_reads = reader.reads.load(AOrdering::Relaxed);
        assert!(first_reads >= 1);

        // Second execute, same plan + version: hit. No new reads.
        let _ = collect_rows(executor.execute(plan).await.unwrap().rows).await;
        let second_reads = reader.reads.load(AOrdering::Relaxed);
        assert_eq!(
            second_reads, first_reads,
            "cache hit should not call reader"
        );
    }

    #[tokio::test]
    async fn cache_invalidated_on_version_bump() {
        use super::super::cache::{LruResultCache, ResultCache};
        use std::sync::atomic::{AtomicU64, Ordering as AOrdering};

        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(0xAA, SeqNum(1), b"v1".to_vec());
        let cache: Arc<dyn ResultCache> = Arc::new(LruResultCache::default());
        let version = Arc::new(AtomicU64::new(0));
        let v = version.clone();
        let version_fn: Arc<dyn Fn() -> u64 + Send + Sync> =
            Arc::new(move || v.load(AOrdering::Acquire));
        let executor =
            LocalMeshQueryExecutor::with_cache(reader.clone(), cache.clone(), version_fn);
        let plan = atomic_plan(OperatorPlan::AtRead {
            origin: 0xAA,
            seq: SeqNum(1),
        });

        // Cache the result under version 0.
        let _ = collect_rows(executor.execute(plan.clone()).await.unwrap().rows).await;
        assert_eq!(cache.len(), 1);

        // Bump version (simulates a capability index mutation).
        version.fetch_add(1, AOrdering::AcqRel);

        // Same plan, new version → new cache entry (the old one
        // becomes unreachable by key but isn't dropped until LRU).
        let _ = collect_rows(executor.execute(plan).await.unwrap().rows).await;
        assert_eq!(cache.len(), 2, "different version → new entry");
    }

    #[tokio::test]
    async fn cache_bypass_skips_both_lookup_and_writeback() {
        use super::super::cache::{CachePolicy, LruResultCache, ResultCache};

        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(0xAA, SeqNum(1), b"v".to_vec());
        let cache: Arc<dyn ResultCache> = Arc::new(LruResultCache::default());
        let version_fn: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(|| 0);
        let executor =
            LocalMeshQueryExecutor::with_cache(reader.clone(), cache.clone(), version_fn);

        let plan = atomic_plan(OperatorPlan::AtRead {
            origin: 0xAA,
            seq: SeqNum(1),
        });
        let opts = ExecuteOptions {
            bypass_cache: true,
            cache_policy: CachePolicy::Permanent,
        };
        let _ = collect_rows(executor.execute_with(plan, opts).await.unwrap().rows).await;
        assert_eq!(cache.len(), 0, "bypass must not write back");
    }

    #[tokio::test]
    async fn cache_permanent_policy_survives_ttl_window() {
        use super::super::cache::{CachePolicy, LruResultCache, ResultCache};
        use std::time::Duration;

        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(0xAA, SeqNum(1), b"v".to_vec());
        let cache: Arc<dyn ResultCache> = Arc::new(LruResultCache::default());
        let version_fn: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(|| 0);
        let executor =
            LocalMeshQueryExecutor::with_cache(reader.clone(), cache.clone(), version_fn);

        let plan = atomic_plan(OperatorPlan::AtRead {
            origin: 0xAA,
            seq: SeqNum(1),
        });
        let opts = ExecuteOptions {
            bypass_cache: false,
            cache_policy: CachePolicy::Permanent,
        };
        let _ = collect_rows(
            executor
                .execute_with(plan.clone(), opts)
                .await
                .unwrap()
                .rows,
        )
        .await;

        // Wait past the default TTL window. Permanent should
        // still hit.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let key =
            super::super::cache::CacheKey::for_plan(&plan, 0).expect("postcard-encodable plan");
        assert!(cache.get(&key).is_some(), "permanent never expires by time");
    }

    // BUG_AUDIT_2026_11_14 MDB-07: a cache hit honours the requesting
    // call's freshness bound, not only the policy the entry was stored
    // under. Pre-fix a `TimeBound { ttl: 0 }` request was served the
    // entry a `Permanent` request had stored, missing the newer row.
    #[tokio::test]
    async fn cache_hit_honours_the_requests_own_ttl() {
        use super::super::cache::{CachePolicy, LruResultCache, ResultCache};
        use std::time::Duration;

        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(0xAA, SeqNum(1), b"v1".to_vec());
        let cache: Arc<dyn ResultCache> = Arc::new(LruResultCache::default());
        let version_fn: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(|| 0);
        let executor =
            LocalMeshQueryExecutor::with_cache(reader.clone(), cache.clone(), version_fn);
        let plan = atomic_plan(OperatorPlan::BetweenRead {
            origin: 0xAA,
            start: SeqNum(1),
            end: SeqNum(10),
        });
        let run = |policy| {
            let executor = &executor;
            let plan = plan.clone();
            async move {
                let opts = ExecuteOptions {
                    bypass_cache: false,
                    cache_policy: policy,
                };
                collect_rows(executor.execute_with(plan, opts).await.unwrap().rows)
                    .await
                    .len()
            }
        };

        assert_eq!(run(CachePolicy::Permanent).await, 1);
        reader.append(0xAA, SeqNum(2), b"v2".to_vec());
        // An entry younger than the request's TTL is still served.
        let an_hour = CachePolicy::TimeBound {
            ttl: Duration::from_secs(3600),
        };
        assert_eq!(run(an_hour).await, 1, "a fresh-enough entry is a hit");
        // A zero TTL accepts no cached entry: the query re-runs.
        let zero = CachePolicy::TimeBound {
            ttl: Duration::ZERO,
        };
        assert_eq!(run(zero).await, 2, "an entry older than the TTL is a miss");
    }

    #[tokio::test]
    async fn at_read_emits_single_row() {
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(0xAA, SeqNum(7), b"payload-7".to_vec());

        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = atomic_plan(OperatorPlan::AtRead {
            origin: 0xAA,
            seq: SeqNum(7),
        });

        let running = executor.execute(plan).await.unwrap();
        let rows = collect_rows(running.rows).await;
        assert_eq!(rows.len(), 1);
        let row = rows.into_iter().next().unwrap().unwrap();
        assert_eq!(row.origin, 0xAA);
        assert_eq!(row.seq, SeqNum(7));
        assert_eq!(row.payload, b"payload-7");
    }

    #[tokio::test]
    async fn at_read_emits_empty_stream_when_seq_missing() {
        // Missing seq is a non-error: the stream is just
        // empty. HistoricalRangeUnavailable is the planner's
        // job (it knows what holders advertised); the
        // executor's job is to read what's there.
        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = atomic_plan(OperatorPlan::AtRead {
            origin: 0xAA,
            seq: SeqNum(99),
        });

        let running = executor.execute(plan).await.unwrap();
        let rows = collect_rows(running.rows).await;
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn between_read_emits_rows_in_seq_order() {
        let reader = Arc::new(InMemoryChainReader::default());
        for s in [3u64, 5, 7, 11, 13] {
            reader.append(0xAB, SeqNum(s), format!("p-{s}").into_bytes());
        }
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = atomic_plan(OperatorPlan::BetweenRead {
            origin: 0xAB,
            start: SeqNum(5),
            end: SeqNum(12),
        });

        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        let seqs: Vec<u64> = rows.iter().map(|r| r.seq.0).collect();
        assert_eq!(seqs, vec![5, 7, 11]);
        assert!(rows.iter().all(|r| r.origin == 0xAB));
    }

    #[tokio::test]
    async fn between_read_half_open_excludes_end() {
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(0xAB, SeqNum(5), b"five".to_vec());
        reader.append(0xAB, SeqNum(10), b"ten".to_vec());

        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = atomic_plan(OperatorPlan::BetweenRead {
            origin: 0xAB,
            start: SeqNum(5),
            end: SeqNum(10),
        });

        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, SeqNum(5));
    }

    #[tokio::test]
    async fn latest_read_returns_tip() {
        let reader = Arc::new(InMemoryChainReader::default());
        for s in [1u64, 4, 9] {
            reader.append(0xCD, SeqNum(s), format!("p-{s}").into_bytes());
        }
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = atomic_plan(OperatorPlan::LatestRead { origin: 0xCD });

        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, SeqNum(9));
        assert_eq!(rows[0].payload, b"p-9");
    }

    #[tokio::test]
    async fn latest_read_empty_chain_yields_empty_stream() {
        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = atomic_plan(OperatorPlan::LatestRead { origin: 0xCD });

        let rows = collect_rows(executor.execute(plan).await.unwrap().rows).await;
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn cancel_short_circuits_stream() {
        let reader = Arc::new(InMemoryChainReader::default());
        for s in 1u64..=10 {
            reader.append(0xEF, SeqNum(s), format!("p-{s}").into_bytes());
        }
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = atomic_plan(OperatorPlan::BetweenRead {
            origin: 0xEF,
            start: SeqNum(1),
            end: SeqNum(11),
        });

        let running = executor.execute(plan).await.unwrap();
        running.handle.cancel();
        assert!(running.handle.is_cancelled());

        let rows = collect_rows(running.rows).await;
        // Every item is QueryCancelled because cancel was
        // flipped before the first poll. Stream length still
        // equals the underlying row count — cancellation is
        // cooperative, not a hard abort.
        assert_eq!(rows.len(), 10);
        assert!(
            rows.iter()
                .all(|r| matches!(r, Err(MeshError::QueryCancelled))),
            "expected all-QueryCancelled, got {rows:?}"
        );
    }

    #[tokio::test]
    async fn handle_id_is_unique_per_execute() {
        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        let p = || atomic_plan(OperatorPlan::LatestRead { origin: 0x01 });

        let r1 = executor.execute(p()).await.unwrap();
        let r2 = executor.execute(p()).await.unwrap();
        let r3 = executor.execute(p()).await.unwrap();
        assert_ne!(r1.handle.id(), r2.handle.id());
        assert_ne!(r2.handle.id(), r3.handle.id());
    }

    #[tokio::test]
    async fn not_yet_implemented_surfaces_planner_error() {
        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = atomic_plan(OperatorPlan::NotYetImplemented {
            detail: "Join (Phase D)".to_string(),
            input: None,
        });

        let err = executor.execute(plan).await.unwrap_err();
        match err {
            MeshError::PlannerError { detail } => {
                assert!(detail.contains("Join (Phase D)"), "got: {detail}");
            }
            other => panic!("expected PlannerError, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn lineage_emit_yields_one_row_per_entry_in_walk_order() {
        use crate::adapter::net::behavior::meshdb::planner::{LineageDirection, LineageEntry};

        // Reader is unused for LineageEmit (walk happens at
        // plan time, executor just translates entries).
        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = atomic_plan(OperatorPlan::LineageEmit {
            origin: 0xAA,
            direction: LineageDirection::Back,
            entries: vec![
                LineageEntry {
                    origin: 0xAA,
                    depth: 0,
                    tip_seq: Some(SeqNum(7)),
                },
                LineageEntry {
                    origin: 0xBB,
                    depth: 1,
                    tip_seq: None,
                },
                LineageEntry {
                    origin: 0xCC,
                    depth: 2,
                    tip_seq: Some(SeqNum(42)),
                },
            ],
        });

        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        assert_eq!((rows[0].origin, rows[0].seq), (0xAA, SeqNum(7)));
        // tip_seq=None → seq sentinel 0
        assert_eq!((rows[1].origin, rows[1].seq), (0xBB, SeqNum(0)));
        assert_eq!((rows[2].origin, rows[2].seq), (0xCC, SeqNum(42)));
        // payload empty by Phase C convention.
        assert!(rows.iter().all(|r| r.payload.is_empty()));
    }

    #[tokio::test]
    async fn hash_join_payload_keyed_matches_on_json_field() {
        use crate::adapter::net::behavior::meshdb::planner::{CostEstimate, JoinKeyMode};
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        // Two chains with JSON payloads carrying a shared
        // "request_id" field. Join on payload.request_id.
        let a = 0x111;
        let b = 0x222;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(
            a,
            SeqNum(1),
            br#"{"request_id":"r-1","kind":"req"}"#.to_vec(),
        );
        reader.append(
            a,
            SeqNum(2),
            br#"{"request_id":"r-2","kind":"req"}"#.to_vec(),
        );
        reader.append(
            b,
            SeqNum(1),
            br#"{"request_id":"r-1","kind":"resp"}"#.to_vec(),
        );
        reader.append(
            b,
            SeqNum(2),
            br#"{"request_id":"r-3","kind":"resp"}"#.to_vec(),
        );
        let executor = LocalMeshQueryExecutor::new(reader);

        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: a,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    right: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: b,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    key_mode: JoinKeyMode::Field("request_id".to_string()),
                    kind: JoinKind::Inner,
                    strategy: super::super::planner::JoinStrategy::HashBroadcast,
                    watermark: Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        let decoded: JoinedRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.left.as_ref().unwrap().origin, a);
        assert_eq!(decoded.right.as_ref().unwrap().origin, b);
        // Both rows had request_id = "r-1".
    }

    #[tokio::test]
    async fn sort_merge_inner_join_matches_pairs() {
        use crate::adapter::net::behavior::meshdb::planner::{
            CostEstimate, JoinKeyMode, JoinStrategy,
        };
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        let a = 0x111;
        let b = 0x222;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(a, SeqNum(1), b"a-1".to_vec());
        reader.append(a, SeqNum(2), b"a-2".to_vec());
        reader.append(a, SeqNum(3), b"a-3".to_vec());
        reader.append(b, SeqNum(2), b"b-2".to_vec());
        reader.append(b, SeqNum(3), b"b-3".to_vec());
        reader.append(b, SeqNum(4), b"b-4".to_vec());
        let executor = LocalMeshQueryExecutor::new(reader);

        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: a,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    right: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: b,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    key_mode: JoinKeyMode::Seq,
                    kind: JoinKind::Inner,
                    strategy: JoinStrategy::SortMerge,
                    watermark: Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        // seqs 2 + 3 match → 2 pairs.
        assert_eq!(rows.len(), 2);
        let mut decoded: Vec<JoinedRowPayload> = rows
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        decoded.sort_by_key(|j| j.left.as_ref().unwrap().seq);
        assert_eq!(decoded[0].left.as_ref().unwrap().payload, b"a-2");
        assert_eq!(decoded[0].right.as_ref().unwrap().payload, b"b-2");
        assert_eq!(decoded[1].left.as_ref().unwrap().payload, b"a-3");
        assert_eq!(decoded[1].right.as_ref().unwrap().payload, b"b-3");
    }

    #[tokio::test]
    async fn sort_merge_full_outer_emits_unmatched_on_both_sides() {
        use crate::adapter::net::behavior::meshdb::planner::{
            CostEstimate, JoinKeyMode, JoinStrategy,
        };
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        let a = 0x111;
        let b = 0x222;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(a, SeqNum(1), b"a-1".to_vec());
        reader.append(a, SeqNum(2), b"a-2".to_vec());
        reader.append(b, SeqNum(2), b"b-2".to_vec());
        reader.append(b, SeqNum(3), b"b-3".to_vec());
        let executor = LocalMeshQueryExecutor::new(reader);

        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: a,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    right: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: b,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    key_mode: JoinKeyMode::Seq,
                    kind: JoinKind::FullOuter,
                    strategy: JoinStrategy::SortMerge,
                    watermark: Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        let decoded: Vec<JoinedRowPayload> = rows
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        let lo = decoded
            .iter()
            .filter(|j| j.left.is_some() && j.right.is_none())
            .count();
        let ro = decoded
            .iter()
            .filter(|j| j.left.is_none() && j.right.is_some())
            .count();
        let m = decoded
            .iter()
            .filter(|j| j.left.is_some() && j.right.is_some())
            .count();
        assert_eq!(lo, 1);
        assert_eq!(ro, 1);
        assert_eq!(m, 1);
    }

    #[tokio::test]
    async fn hash_join_inner_on_origin_matches_pairs() {
        use crate::adapter::net::behavior::meshdb::planner::{CostEstimate, JoinKeyMode};
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        // Left chain X with 3 events; right chain X has 2.
        // (Same origin → both sides hash to the same key.)
        let chain = 0xABCD;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(chain, SeqNum(1), b"L-1".to_vec());
        reader.append(chain, SeqNum(2), b"L-2".to_vec());
        let executor = LocalMeshQueryExecutor::new(reader);

        // Both sides read the same chain; with origin-keyed
        // join, every left-row hashes to the same key, so
        // each right row matches every left row.
        let leaf = |o: u64, s: u64| OperatorNode {
            operator: OperatorPlan::AtRead {
                origin: o,
                seq: SeqNum(s),
            },
            target_nodes: vec![],
            cost: CostEstimate::default(),
        };
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(leaf(chain, 1)),
                    right: Box::new(leaf(chain, 2)),
                    key_mode: JoinKeyMode::Origin,
                    kind: JoinKind::Inner,
                    strategy: super::super::planner::JoinStrategy::HashBroadcast,
                    watermark: Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };

        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        // 1 left row * 1 right row = 1 pair.
        assert_eq!(rows.len(), 1);
        // Sentinel row markers.
        assert_eq!(rows[0].origin, 0);
        assert_eq!(rows[0].seq, SeqNum(0));
        let decoded: JoinedRowPayload =
            postcard::from_bytes(&rows[0].payload).expect("decode JoinedRowPayload");
        assert_eq!(decoded.left.as_ref().unwrap().payload, b"L-1");
        assert_eq!(decoded.right.as_ref().unwrap().payload, b"L-2");
    }

    #[tokio::test]
    async fn hash_join_seq_key_only_matches_equal_seqs() {
        use crate::adapter::net::behavior::meshdb::planner::{CostEstimate, JoinKeyMode};
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        // Two different chains; join on seq. Only rows that
        // share seq numbers across the chains match.
        let a = 0x111;
        let b = 0x222;
        let reader = Arc::new(InMemoryChainReader::default());
        // Chain A: seqs 1, 2, 3
        reader.append(a, SeqNum(1), b"a-1".to_vec());
        reader.append(a, SeqNum(2), b"a-2".to_vec());
        reader.append(a, SeqNum(3), b"a-3".to_vec());
        // Chain B: seqs 2, 4
        reader.append(b, SeqNum(2), b"b-2".to_vec());
        reader.append(b, SeqNum(4), b"b-4".to_vec());

        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: a,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    right: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: b,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    key_mode: JoinKeyMode::Seq,
                    kind: JoinKind::Inner,
                    strategy: super::super::planner::JoinStrategy::HashBroadcast,
                    watermark: Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        // Only seq=2 is in both chains → one matched pair.
        assert_eq!(rows.len(), 1);
        let decoded: JoinedRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.left.unwrap().payload, b"a-2");
        assert_eq!(decoded.right.unwrap().payload, b"b-2");
    }

    #[tokio::test]
    async fn hash_join_left_outer_emits_unmatched_lefts() {
        use crate::adapter::net::behavior::meshdb::planner::{CostEstimate, JoinKeyMode};
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        // Left chain a: seqs 1,2,3. Right chain b: seqs 2.
        // LeftOuter on seq → seq=2 matches, seqs 1 & 3 emit
        // with right=None.
        let a = 0x100;
        let b = 0x200;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(a, SeqNum(1), b"a-1".to_vec());
        reader.append(a, SeqNum(2), b"a-2".to_vec());
        reader.append(a, SeqNum(3), b"a-3".to_vec());
        reader.append(b, SeqNum(2), b"b-2".to_vec());

        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: a,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    right: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: b,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    key_mode: JoinKeyMode::Seq,
                    kind: JoinKind::LeftOuter,
                    strategy: super::super::planner::JoinStrategy::HashBroadcast,
                    watermark: Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };

        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        // 3 left rows → 3 output rows (one matched, two with right=None).
        assert_eq!(rows.len(), 3);
        let mut decoded: Vec<JoinedRowPayload> = rows
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        decoded.sort_by_key(|j| j.left.as_ref().unwrap().seq);
        // seq=1 left, right=None
        assert_eq!(decoded[0].left.as_ref().unwrap().seq, SeqNum(1));
        assert!(decoded[0].right.is_none());
        // seq=2 left, right=b-2
        assert_eq!(decoded[1].left.as_ref().unwrap().seq, SeqNum(2));
        assert_eq!(decoded[1].right.as_ref().unwrap().payload, b"b-2");
        // seq=3 left, right=None
        assert_eq!(decoded[2].left.as_ref().unwrap().seq, SeqNum(3));
        assert!(decoded[2].right.is_none());
    }

    #[tokio::test]
    async fn hash_join_right_outer_emits_unmatched_rights() {
        use crate::adapter::net::behavior::meshdb::planner::{CostEstimate, JoinKeyMode};
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        // Left chain a: seqs 1,2. Right chain b: seqs 2,3,4.
        // RightOuter on seq → seq=2 matches, seqs 3 & 4 emit
        // with left=None.
        let a = 0x100;
        let b = 0x200;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(a, SeqNum(1), b"a-1".to_vec());
        reader.append(a, SeqNum(2), b"a-2".to_vec());
        reader.append(b, SeqNum(2), b"b-2".to_vec());
        reader.append(b, SeqNum(3), b"b-3".to_vec());
        reader.append(b, SeqNum(4), b"b-4".to_vec());

        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: a,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    right: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: b,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    key_mode: JoinKeyMode::Seq,
                    kind: JoinKind::RightOuter,
                    strategy: super::super::planner::JoinStrategy::HashBroadcast,
                    watermark: Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };

        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        let mut decoded: Vec<JoinedRowPayload> = rows
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        decoded.sort_by_key(|j| j.right.as_ref().unwrap().seq);
        // seq=2 right, left=a-2
        assert_eq!(decoded[0].right.as_ref().unwrap().seq, SeqNum(2));
        assert_eq!(decoded[0].left.as_ref().unwrap().payload, b"a-2");
        // seq=3 right, left=None
        assert_eq!(decoded[1].right.as_ref().unwrap().seq, SeqNum(3));
        assert!(decoded[1].left.is_none());
        // seq=4 right, left=None
        assert_eq!(decoded[2].right.as_ref().unwrap().seq, SeqNum(4));
        assert!(decoded[2].left.is_none());
    }

    #[tokio::test]
    async fn hash_join_full_outer_emits_unmatched_on_both_sides() {
        use crate::adapter::net::behavior::meshdb::planner::{CostEstimate, JoinKeyMode};
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        // Left a: 1,2. Right b: 2,3. FullOuter on seq:
        //   seq=1 → (a-1, None)
        //   seq=2 → (a-2, b-2)
        //   seq=3 → (None, b-3)
        let a = 0x100;
        let b = 0x200;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(a, SeqNum(1), b"a-1".to_vec());
        reader.append(a, SeqNum(2), b"a-2".to_vec());
        reader.append(b, SeqNum(2), b"b-2".to_vec());
        reader.append(b, SeqNum(3), b"b-3".to_vec());

        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: a,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    right: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: b,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    key_mode: JoinKeyMode::Seq,
                    kind: JoinKind::FullOuter,
                    strategy: super::super::planner::JoinStrategy::HashBroadcast,
                    watermark: Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };

        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        let decoded: Vec<JoinedRowPayload> = rows
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        // Three buckets: (left-only), (matched), (right-only).
        let left_only = decoded
            .iter()
            .filter(|j| j.left.is_some() && j.right.is_none())
            .count();
        let right_only = decoded
            .iter()
            .filter(|j| j.left.is_none() && j.right.is_some())
            .count();
        let matched = decoded
            .iter()
            .filter(|j| j.left.is_some() && j.right.is_some())
            .count();
        assert_eq!(left_only, 1, "decoded = {decoded:?}");
        assert_eq!(right_only, 1, "decoded = {decoded:?}");
        assert_eq!(matched, 1, "decoded = {decoded:?}");
        // None-None is illegal — defensive check.
        assert_eq!(
            decoded
                .iter()
                .filter(|j| j.left.is_none() && j.right.is_none())
                .count(),
            0
        );
    }

    // Helper: a row whose JSON payload may or may not carry the
    // join field. `JoinKeyMode::Field(path)` extraction returns
    // `None` when the field is absent — that's the no-key case
    // the OUTER-join paths must still preserve.
    fn json_row(origin: u64, seq: u64, json: &str) -> ResultRow {
        ResultRow {
            origin,
            seq: SeqNum(seq),
            payload: json.as_bytes().to_vec(),
        }
    }

    // Regression for finding #20: LEFT/RIGHT OUTER hash-join must
    // emit preserved-side rows whose `Field` key is missing — they
    // can't match, but they must still appear with the other side
    // None. Pre-fix `build_hash_join_table` dropped them entirely.
    #[test]
    fn hash_join_left_outer_emits_no_key_lefts() {
        use crate::adapter::net::behavior::meshdb::planner::JoinKeyMode;
        use crate::adapter::net::behavior::meshdb::query::JoinedRowPayload;

        let key_mode = JoinKeyMode::Field("k".to_string());
        // Left: one row with the key ("v"), one row missing it.
        let left = vec![
            json_row(0x100, 1, r#"{"k":"v"}"#),
            json_row(0x100, 2, r#"{"other":"x"}"#), // no "k" → no key
        ];
        // Right matches the keyed left row.
        let right = vec![json_row(0x200, 9, r#"{"k":"v"}"#)];

        let out =
            hash_join_one_sided(left, right, &key_mode, true, false, "broadcast-hash").unwrap();
        let decoded: Vec<JoinedRowPayload> = out
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        assert_eq!(decoded.len(), 2, "decoded = {decoded:?}");
        // The matched row.
        let matched = decoded
            .iter()
            .filter(|j| j.left.is_some() && j.right.is_some())
            .count();
        assert_eq!(matched, 1, "matched: decoded = {decoded:?}");
        // The no-key left must be present, unmatched (right=None).
        let no_key = decoded
            .iter()
            .find(|j| j.left.as_ref().map(|l| l.seq) == Some(SeqNum(2)))
            .expect("no-key left row must be emitted");
        assert!(
            no_key.right.is_none(),
            "no-key left must never match: {no_key:?}"
        );
    }

    // Regression for finding #20 (RightOuter is the symmetric
    // case — the right side is preserved/built).
    #[test]
    fn hash_join_right_outer_emits_no_key_rights() {
        use crate::adapter::net::behavior::meshdb::planner::JoinKeyMode;
        use crate::adapter::net::behavior::meshdb::query::JoinedRowPayload;

        let key_mode = JoinKeyMode::Field("k".to_string());
        let left = vec![json_row(0x100, 1, r#"{"k":"v"}"#)];
        let right = vec![
            json_row(0x200, 8, r#"{"k":"v"}"#),
            json_row(0x200, 9, r#"{"nope":1}"#), // no "k" → no key
        ];

        // RightOuter dispatches as build-on-right with swap=true.
        let out =
            hash_join_one_sided(right, left, &key_mode, true, true, "broadcast-hash").unwrap();
        let decoded: Vec<JoinedRowPayload> = out
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        assert_eq!(decoded.len(), 2, "decoded = {decoded:?}");
        let no_key = decoded
            .iter()
            .find(|j| j.right.as_ref().map(|r| r.seq) == Some(SeqNum(9)))
            .expect("no-key right row must be emitted");
        assert!(
            no_key.left.is_none(),
            "no-key right must never match: {no_key:?}"
        );
    }

    // Inner join must NOT emit no-key rows (they match nothing and
    // inner drops unmatched) — guards against over-emitting.
    #[test]
    fn hash_join_inner_drops_no_key_rows() {
        use crate::adapter::net::behavior::meshdb::planner::JoinKeyMode;
        use crate::adapter::net::behavior::meshdb::query::JoinedRowPayload;

        let key_mode = JoinKeyMode::Field("k".to_string());
        let left = vec![
            json_row(0x100, 1, r#"{"k":"v"}"#),
            json_row(0x100, 2, r#"{"other":"x"}"#), // no key
        ];
        let right = vec![json_row(0x200, 9, r#"{"k":"v"}"#)];

        let out =
            hash_join_one_sided(left, right, &key_mode, false, false, "broadcast-hash").unwrap();
        let decoded: Vec<JoinedRowPayload> = out
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        // Only the matched pair; no-key left dropped.
        assert_eq!(decoded.len(), 1, "decoded = {decoded:?}");
        assert!(decoded[0].left.is_some() && decoded[0].right.is_some());
    }

    // Regression for finding #32: sort-merge join must carry no-key
    // rows through and emit them unmatched on the preserved side,
    // matching the hash-join family.
    #[test]
    fn sort_merge_full_outer_emits_no_key_rows_on_both_sides() {
        use crate::adapter::net::behavior::meshdb::planner::JoinKeyMode;
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};

        let key_mode = JoinKeyMode::Field("k".to_string());
        let left = vec![
            json_row(0x100, 1, r#"{"k":"v"}"#),
            json_row(0x100, 2, r#"{"missing":1}"#), // no key
        ];
        let right = vec![
            json_row(0x200, 8, r#"{"k":"v"}"#),
            json_row(0x200, 9, r#"{"alsomissing":1}"#), // no key
        ];

        let out = sort_merge_join(left, right, &key_mode, JoinKind::FullOuter).unwrap();
        let decoded: Vec<JoinedRowPayload> = out
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        // matched(v,v) + left-only(seq2) + right-only(seq9) = 3.
        assert_eq!(decoded.len(), 3, "decoded = {decoded:?}");
        let left_no_key = decoded
            .iter()
            .find(|j| j.left.as_ref().map(|l| l.seq) == Some(SeqNum(2)))
            .expect("no-key left must be emitted");
        assert!(left_no_key.right.is_none());
        let right_no_key = decoded
            .iter()
            .find(|j| j.right.as_ref().map(|r| r.seq) == Some(SeqNum(9)))
            .expect("no-key right must be emitted");
        assert!(right_no_key.left.is_none());
    }

    // BUG_AUDIT_2026_11_14 MDB-04: the hash full-outer join keeps a
    // right row whose join field is missing. Pre-fix the right-side
    // table build dropped it, while the left side's no-key rows were
    // already kept.
    #[test]
    fn hash_join_full_outer_emits_no_key_rows_on_both_sides() {
        use crate::adapter::net::behavior::meshdb::planner::JoinKeyMode;
        use crate::adapter::net::behavior::meshdb::query::JoinedRowPayload;

        let key_mode = JoinKeyMode::Field("k".to_string());
        let left = vec![
            json_row(0x100, 1, r#"{"k":"v"}"#),
            json_row(0x100, 2, r#"{"missing":1}"#), // no key
        ];
        let right = vec![
            json_row(0x200, 8, r#"{"k":"v"}"#),
            json_row(0x200, 9, r#"{"other":1}"#), // no key
        ];

        let out = hash_join_full_outer(left, right, &key_mode, "broadcast-hash").unwrap();
        let decoded: Vec<JoinedRowPayload> = out
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        // matched(v,v) + left-only(seq2) + right-only(seq9) = 3.
        assert_eq!(decoded.len(), 3, "decoded = {decoded:?}");
        let left_no_key = decoded
            .iter()
            .find(|j| j.left.as_ref().map(|l| l.seq) == Some(SeqNum(2)))
            .expect("no-key left must be emitted");
        assert!(left_no_key.right.is_none());
        let right_no_key = decoded
            .iter()
            .find(|j| j.right.as_ref().map(|r| r.seq) == Some(SeqNum(9)))
            .expect("no-key right must be emitted");
        assert!(right_no_key.left.is_none());
    }

    // BUG_AUDIT_2026_11_14 MDB-05: an explicit JSON null is a NULL
    // join key and matches nothing, not even another null. Pre-fix
    // it keyed as the bytes `null`, so every null row on one side
    // paired with every null row on the other. Under an outer join
    // the null rows still appear, unmatched.
    #[test]
    fn explicit_null_join_keys_match_nothing() {
        use crate::adapter::net::behavior::meshdb::planner::JoinKeyMode;
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};

        let key_mode = JoinKeyMode::Field("k".to_string());
        for strategy in [JoinStrategy::HashBroadcast, JoinStrategy::SortMerge] {
            for kind in [
                JoinKind::Inner,
                JoinKind::LeftOuter,
                JoinKind::RightOuter,
                JoinKind::FullOuter,
            ] {
                let left = vec![
                    json_row(0x100, 1, r#"{"k":null}"#),
                    json_row(0x100, 2, r#"{"k":null}"#),
                ];
                let right = vec![json_row(0x200, 9, r#"{"k":null}"#)];
                let out =
                    join_rows(left, right, &key_mode, kind, strategy, "broadcast-hash").unwrap();
                let decoded: Vec<JoinedRowPayload> = out
                    .iter()
                    .map(|r| postcard::from_bytes(&r.payload).unwrap())
                    .collect();
                assert!(
                    decoded
                        .iter()
                        .all(|j| j.left.is_none() || j.right.is_none()),
                    "{strategy:?} {kind:?}: a null key matched: {decoded:?}"
                );
                let expected = match kind {
                    JoinKind::Inner => 0,
                    JoinKind::LeftOuter => 2,
                    JoinKind::RightOuter => 1,
                    JoinKind::FullOuter => 3,
                };
                assert_eq!(
                    decoded.len(),
                    expected,
                    "{strategy:?} {kind:?}: {decoded:?}"
                );
            }
        }
    }

    // Sort-merge LeftOuter must preserve the no-key left but NOT
    // emit the no-key right (right is not the preserved side here).
    #[test]
    fn sort_merge_left_outer_preserves_only_left_no_key() {
        use crate::adapter::net::behavior::meshdb::planner::JoinKeyMode;
        use crate::adapter::net::behavior::meshdb::query::{JoinKind, JoinedRowPayload};

        let key_mode = JoinKeyMode::Field("k".to_string());
        let left = vec![json_row(0x100, 2, r#"{"missing":1}"#)]; // no key
        let right = vec![json_row(0x200, 9, r#"{"alsomissing":1}"#)]; // no key

        let out = sort_merge_join(left, right, &key_mode, JoinKind::LeftOuter).unwrap();
        let decoded: Vec<JoinedRowPayload> = out
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        // Only the no-key left appears; the no-key right is dropped.
        assert_eq!(decoded.len(), 1, "decoded = {decoded:?}");
        assert_eq!(decoded[0].left.as_ref().unwrap().seq, SeqNum(2));
        assert!(decoded[0].right.is_none());
    }

    #[tokio::test]
    async fn aggregate_count_no_group_by_returns_single_row_with_total() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{AggregateRowPayload, AggregateValue};

        let chain = 0xABCD;
        let reader = Arc::new(InMemoryChainReader::default());
        for s in 1..=5u64 {
            reader.append(chain, SeqNum(s), format!("p-{s}").into_bytes());
        }
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateCount {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };

        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.group, None);
        assert_eq!(decoded.value, AggregateValue::Count(5));
    }

    #[tokio::test]
    async fn aggregate_count_group_by_origin_returns_per_chain_count() {
        use crate::adapter::net::behavior::meshdb::planner::{CostEstimate, JoinKeyMode};
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, GroupKey,
        };
        use std::collections::HashMap;

        // The local executor's HashJoin reuses both chains as
        // input rows; we drive a similar cross-chain pattern
        // via HashJoin output rows... actually simpler: emit a
        // sequence of rows from two BetweenReads stitched via a
        // joinless leaf source. For Phase E-1 we only need
        // multiple rows from one chain; group_by Origin then
        // yields one bucket. To exercise two buckets, use a
        // HashJoin with origin-mode then group by origin =
        // overkill. Instead, use two AtReads via a contrived
        // composite — not possible without a Union operator.
        //
        // Workaround: feed rows from a HashJoin Inner whose
        // sentinel output rows all share origin=0; group_by
        // Origin then puts everything in one bucket. Useful as
        // a sanity check.
        //
        // Better: directly call execute_aggregate_count over a
        // hand-crafted row Vec — that exercises the grouping
        // logic without composing operators we don't yet have.
        // Phase E-2's Union operator (or a richer test
        // harness) is the right place to test multi-bucket
        // origin-grouped aggregates over executor-emitted rows.
        let rows = vec![
            ResultRow {
                origin: 0xAA,
                seq: SeqNum(1),
                payload: vec![],
            },
            ResultRow {
                origin: 0xAA,
                seq: SeqNum(2),
                payload: vec![],
            },
            ResultRow {
                origin: 0xBB,
                seq: SeqNum(1),
                payload: vec![],
            },
            ResultRow {
                origin: 0xCC,
                seq: SeqNum(1),
                payload: vec![],
            },
            ResultRow {
                origin: 0xCC,
                seq: SeqNum(2),
                payload: vec![],
            },
            ResultRow {
                origin: 0xCC,
                seq: SeqNum(3),
                payload: vec![],
            },
        ];
        let out = super::execute_aggregate_count(&rows, Some(&JoinKeyMode::Origin)).unwrap();
        assert_eq!(out.len(), 3);
        let mut by_origin: HashMap<u64, u64> = HashMap::new();
        for row in &out {
            let decoded: AggregateRowPayload = postcard::from_bytes(&row.payload).unwrap();
            if let Some(GroupKey::Origin(o)) = decoded.group {
                if let AggregateValue::Count(c) = decoded.value {
                    by_origin.insert(o, c);
                }
            }
        }
        assert_eq!(by_origin.get(&0xAA), Some(&2));
        assert_eq!(by_origin.get(&0xBB), Some(&1));
        assert_eq!(by_origin.get(&0xCC), Some(&3));

        let _ = CostEstimate::default(); // silence unused-import lint
    }

    #[tokio::test]
    async fn aggregate_count_group_by_seq_buckets_by_seq() {
        use crate::adapter::net::behavior::meshdb::planner::JoinKeyMode;
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, GroupKey,
        };
        use std::collections::HashMap;

        let rows = vec![
            ResultRow {
                origin: 0xAA,
                seq: SeqNum(1),
                payload: vec![],
            },
            ResultRow {
                origin: 0xBB,
                seq: SeqNum(1),
                payload: vec![],
            },
            ResultRow {
                origin: 0xCC,
                seq: SeqNum(7),
                payload: vec![],
            },
        ];
        let out = super::execute_aggregate_count(&rows, Some(&JoinKeyMode::Seq)).unwrap();
        assert_eq!(out.len(), 2);
        let mut by_seq: HashMap<u64, u64> = HashMap::new();
        for row in &out {
            let decoded: AggregateRowPayload = postcard::from_bytes(&row.payload).unwrap();
            if let Some(GroupKey::Seq(SeqNum(s))) = decoded.group {
                if let AggregateValue::Count(c) = decoded.value {
                    by_seq.insert(s, c);
                }
            }
        }
        assert_eq!(by_seq.get(&1), Some(&2));
        assert_eq!(by_seq.get(&7), Some(&1));
    }

    #[tokio::test]
    async fn aggregate_count_empty_input_returns_zero() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{AggregateRowPayload, AggregateValue};

        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateCount {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::LatestRead { origin: 0xDEAD },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        // Ungrouped aggregate always emits one row, even on
        // empty input (Count = 0).
        assert_eq!(rows.len(), 1);
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.value, AggregateValue::Count(0));
    }

    #[tokio::test]
    async fn aggregate_sum_on_seq_returns_total() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, NumericAggregateKind,
        };

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        for s in [1u64, 3, 7, 11] {
            reader.append(chain, SeqNum(s), vec![]);
        }
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateNumeric {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(20),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                    field_path: "seq".to_string(),
                    kind: NumericAggregateKind::Sum,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };

        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.value, AggregateValue::Sum(22.0));
    }

    #[tokio::test]
    async fn aggregate_avg_on_json_field_returns_mean() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, NumericAggregateKind,
        };

        let chain = 0xBB;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(chain, SeqNum(1), br#"{"latency_ms": 10}"#.to_vec());
        reader.append(chain, SeqNum(2), br#"{"latency_ms": 30}"#.to_vec());
        reader.append(chain, SeqNum(3), br#"{"latency_ms": 50}"#.to_vec());
        reader.append(chain, SeqNum(4), b"not-json".to_vec()); // skipped
        let executor = LocalMeshQueryExecutor::new(reader);

        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateNumeric {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                    field_path: "latency_ms".to_string(),
                    kind: NumericAggregateKind::Avg,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.value, AggregateValue::Avg(Some(30.0)));
    }

    #[tokio::test]
    async fn aggregate_avg_empty_input_returns_avg_none() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, NumericAggregateKind,
        };

        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateNumeric {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::LatestRead { origin: 0xDEAD },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                    field_path: "seq".to_string(),
                    kind: NumericAggregateKind::Avg,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.value, AggregateValue::Avg(None));
    }

    #[tokio::test]
    async fn window_tumbling_seq_buckets_rows_in_order() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{WindowBoundary, WindowSpec};

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        // seqs 1..=7, window size 3 → buckets [0,3), [3,6), [6,9)
        //   bucket 0: seqs 1, 2
        //   bucket 1: seqs 3, 4, 5
        //   bucket 2: seqs 6, 7
        for s in 1..=7u64 {
            reader.append(chain, SeqNum(s), format!("p-{s}").into_bytes());
        }
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::Window {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(20),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    spec: WindowSpec::TumblingSeq { size: 3 },
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        // Buckets emit in seq-asc order; sentinel row's seq
        // carries the bucket start.
        assert_eq!(rows[0].seq, SeqNum(0));
        assert_eq!(rows[1].seq, SeqNum(3));
        assert_eq!(rows[2].seq, SeqNum(6));

        let b0: WindowBoundary = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(b0.start, SeqNum(0));
        assert_eq!(b0.end, SeqNum(3));
        let seqs0: Vec<u64> = b0.rows.iter().map(|r| r.seq.0).collect();
        assert_eq!(seqs0, vec![1, 2]);

        let b1: WindowBoundary = postcard::from_bytes(&rows[1].payload).unwrap();
        assert_eq!(b1.rows.len(), 3);
        let b2: WindowBoundary = postcard::from_bytes(&rows[2].payload).unwrap();
        let seqs2: Vec<u64> = b2.rows.iter().map(|r| r.seq.0).collect();
        assert_eq!(seqs2, vec![6, 7]);
    }

    #[tokio::test]
    async fn window_size_zero_surfaces_planner_error() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::WindowSpec;

        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::Window {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::LatestRead { origin: 0xAA },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    spec: WindowSpec::TumblingSeq { size: 0 },
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let err = executor.execute(plan).await.unwrap_err();
        match err {
            MeshError::PlannerError { detail } => {
                assert!(detail.contains("Window size"));
            }
            other => panic!("expected PlannerError; got {other:?}"),
        }
    }

    /// Review regression: a prior commit rejected
    /// `WindowSpec::TumblingSeq { size }` when `size > u64::MAX/2`
    /// on the theory that adjacent buckets' saturating bounds
    /// would collide. The check was overly restrictive — the
    /// populated buckets `seq / size` for `seq ∈ [0, u64::MAX]`
    /// always produce distinguishable `(start, end)` tuples for
    /// any `size > u64::MAX/2` (at most two such buckets land).
    /// The check was removed; this test pins that large sizes
    /// are accepted at plan time.
    #[tokio::test]
    async fn execute_window_accepts_size_above_u64_max_half() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::WindowSpec;

        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        for size in [u64::MAX / 2 + 1, u64::MAX - 1, u64::MAX] {
            let plan = ExecutionPlan {
                root: OperatorNode {
                    operator: OperatorPlan::Window {
                        input: Box::new(OperatorNode {
                            operator: OperatorPlan::LatestRead { origin: 0xAA },
                            target_nodes: vec![],
                            cost: CostEstimate::default(),
                        }),
                        spec: WindowSpec::TumblingSeq { size },
                    },
                    target_nodes: vec![],
                    cost: CostEstimate::default(),
                },
                total_cost: CostEstimate::default(),
            };
            // The plan executes against an empty reader; the
            // important property is that the planner / executor
            // do NOT reject the `size` at gate time. Empty input
            // → empty output is fine; the failure mode pre-fix
            // was a hard `PlannerError`.
            let result = executor.execute(plan).await;
            assert!(
                result.is_ok(),
                "size={} must be accepted (no adjacent-bucket collision in practice), got {:?}",
                size,
                result
            );
        }
    }

    #[tokio::test]
    async fn aggregate_min_max_over_seq_return_bounds() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, NumericReductionKind,
        };

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        for s in [4u64, 1, 7, 3, 9] {
            reader.append(chain, SeqNum(s), vec![]);
        }
        let executor = LocalMeshQueryExecutor::new(reader);
        let mk = |kind| ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateReduction {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(20),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                    field_path: "seq".to_string(),
                    kind,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let row_value = |plan| async {
            let running = executor.execute(plan).await.unwrap();
            let rows: Vec<ResultRow> = collect_rows(running.rows)
                .await
                .into_iter()
                .map(|r| r.unwrap())
                .collect();
            let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
            decoded.value
        };
        assert_eq!(
            row_value(mk(NumericReductionKind::Min)).await,
            AggregateValue::Min(Some(1.0))
        );
        assert_eq!(
            row_value(mk(NumericReductionKind::Max)).await,
            AggregateValue::Max(Some(9.0))
        );
    }

    #[tokio::test]
    async fn aggregate_percentile_exact_picks_nearest_rank() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, NumericReductionKind,
        };

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        // 10 rows, seq 1..=10.
        for s in 1..=10u64 {
            reader.append(chain, SeqNum(s), vec![]);
        }
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateReduction {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(20),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                    field_path: "seq".to_string(),
                    // p=0.9 -> floor(0.9 * 9) = 8 -> 9th element (0-indexed 8) = 9.0
                    kind: NumericReductionKind::Percentile { p: 0.9 },
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.value, AggregateValue::Percentile(Some(9.0)));
    }

    #[tokio::test]
    async fn aggregate_distinct_count_skips_missing_fields() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{AggregateRowPayload, AggregateValue};

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(chain, SeqNum(1), br#"{"user":"alice"}"#.to_vec());
        reader.append(chain, SeqNum(2), br#"{"user":"bob"}"#.to_vec());
        reader.append(chain, SeqNum(3), br#"{"user":"alice"}"#.to_vec()); // dup
        reader.append(chain, SeqNum(4), b"not-json".to_vec()); // skipped
        reader.append(chain, SeqNum(5), br#"{"user":"carol"}"#.to_vec());
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateDistinct {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                    field_path: "user".to_string(),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        // 3 distinct: alice, bob, carol.
        assert_eq!(decoded.value, AggregateValue::DistinctCount(3));
    }

    // BUG_AUDIT_2026_11_14 MDB-10: an exact aggregate's per-group
    // state is charged before it grows, and the aggregate fails with
    // `QueryBudgetExceeded` rather than allocating past its budget.
    // Pre-fix the bags and distinct sets grew without accounting.
    #[test]
    fn exact_aggregates_fail_past_their_working_memory_budget() {
        use crate::adapter::net::behavior::meshdb::query::NumericReductionKind;

        let rows: Vec<ResultRow> = (0..100u64)
            .map(|i| json_row(0xAA, i, &format!(r#"{{"v":{i}}}"#)))
            .collect();
        // 100 distinct values at >= 65 bytes each, 100 bag values at 8.
        let small = 4 * 1024;
        let ample = 1024 * 1024;
        let over = |r: Result<Vec<ResultRow>, MeshError>| matches!(r, Err(MeshError::QueryBudgetExceeded { used, limit, .. }) if used > limit);

        assert!(over(execute_aggregate_distinct(&rows, None, "v", small)));
        assert!(execute_aggregate_distinct(&rows, None, "v", ample).is_ok());

        let p50 = NumericReductionKind::Percentile { p: 0.5 };
        assert!(over(execute_aggregate_reduction(
            &rows, None, "v", p50, 512
        )));
        assert!(execute_aggregate_reduction(&rows, None, "v", p50, ample).is_ok());

        // Grouped by seq: 100 groups of one value, each group charged.
        let by_seq = Some(&JoinKeyMode::Seq);
        assert!(over(execute_aggregate_distinct(&rows, by_seq, "v", small)));
        assert!(over(execute_aggregate_reduction(
            &rows,
            by_seq,
            "v",
            NumericReductionKind::Max,
            small
        )));
    }

    // BUG_AUDIT_2026_11_14 MDB-10: the local executor caps an exact
    // aggregate's materialized input, as the federated drain already
    // did. Pre-fix the local path aggregated any input size.
    #[tokio::test]
    async fn local_aggregate_input_is_capped() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::NumericReductionKind;

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        for seq in 0..100u64 {
            reader.append(chain, SeqNum(seq), vec![b'x'; 100]);
        }
        // A reduction whose bags stay empty (the payloads carry no
        // `v`), so only the input cap can bite.
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateReduction {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(0),
                            end: SeqNum(1000),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                    field_path: "v".to_string(),
                    kind: NumericReductionKind::Max,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };

        // 100 rows at 164 approximate bytes each = 16 400 bytes.
        let capped =
            LocalMeshQueryExecutor::new(reader.clone()).with_aggregate_memory_bytes(16 * 1024);
        match capped.execute(plan.clone()).await {
            Err(MeshError::QueryBudgetExceeded { used, limit, .. }) => {
                assert_eq!(limit, 16 * 1024);
                assert!(used > limit);
            }
            other => panic!("expected QueryBudgetExceeded, got {:?}", other.map(|_| ())),
        }
        let roomy = LocalMeshQueryExecutor::new(reader).with_aggregate_memory_bytes(17 * 1024);
        assert!(roomy.execute(plan).await.is_ok());
    }

    // MDB-10 review: count, sum and average hold one accumulator per
    // group, not their input, so the exact aggregates' input cap does
    // not apply to them. With it applied, a local count over an input
    // past the budget read the whole range and then failed with
    // `QueryBudgetExceeded` (the same peak memory as answering), where
    // it had returned the count before MDB-10.
    #[tokio::test]
    async fn local_count_sum_avg_fold_their_input_past_the_aggregate_budget() {
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, NumericAggregateKind,
        };
        use crate::adapter::net::behavior::predicate::Predicate;
        use crate::adapter::net::behavior::tag::{TagKey, TaxonomyAxis};

        async fn values(
            executor: &LocalMeshQueryExecutor<InMemoryChainReader>,
            op: OperatorPlan,
        ) -> Vec<AggregateValue> {
            let running = executor
                .execute(atomic_plan(op))
                .await
                .expect("count/sum/avg are not input-capped");
            collect_rows(running.rows)
                .await
                .into_iter()
                .map(|r| {
                    postcard::from_bytes::<AggregateRowPayload>(&r.unwrap().payload)
                        .unwrap()
                        .value
                })
                .collect()
        }

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        let pad = "x".repeat(100);
        for seq in 0..100u64 {
            let payload = format!(r#"{{"v":{seq},"pad":"{pad}"}}"#);
            reader.append(chain, SeqNum(seq), payload.into_bytes());
        }
        // 100 rows of > 170 approximate bytes against a 1 KiB budget.
        let executor = LocalMeshQueryExecutor::new(reader).with_aggregate_memory_bytes(1024);
        let range = || {
            Box::new(OperatorNode {
                operator: OperatorPlan::BetweenRead {
                    origin: chain,
                    start: SeqNum(0),
                    end: SeqNum(1000),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            })
        };
        let numeric = |kind| OperatorPlan::AggregateNumeric {
            input: range(),
            group_by: None,
            field_path: "v".to_string(),
            kind,
        };

        let count = OperatorPlan::AggregateCount {
            input: range(),
            group_by: None,
        };
        assert_eq!(
            values(&executor, count).await,
            vec![AggregateValue::Count(100)]
        );
        let per_seq = OperatorPlan::AggregateCount {
            input: range(),
            group_by: Some(JoinKeyMode::Seq),
        };
        let per_seq = values(&executor, per_seq).await;
        assert_eq!(per_seq.len(), 100);
        assert!(per_seq.iter().all(|v| *v == AggregateValue::Count(1)));
        assert_eq!(
            values(&executor, numeric(NumericAggregateKind::Sum)).await,
            vec![AggregateValue::Sum(4950.0)]
        );
        assert_eq!(
            values(&executor, numeric(NumericAggregateKind::Avg)).await,
            vec![AggregateValue::Avg(Some(49.5))]
        );

        // A filter between the range and the count is folded too.
        let seq_7 = Predicate::Equals {
            key: TagKey {
                axis: TaxonomyAxis::Dataforts,
                key: "seq".to_string(),
            },
            value: "7".to_string(),
        }
        .to_wire();
        let filtered = OperatorPlan::AggregateCount {
            input: Box::new(OperatorNode {
                operator: OperatorPlan::Filter {
                    input: range(),
                    predicate: seq_7,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            }),
            group_by: None,
        };
        assert_eq!(
            values(&executor, filtered).await,
            vec![AggregateValue::Count(1)]
        );
    }

    #[tokio::test]
    async fn aggregate_reduction_empty_input_returns_none() {
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, NumericReductionKind,
        };

        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateReduction {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::LatestRead { origin: 0xDEAD },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                    field_path: "seq".to_string(),
                    kind: NumericReductionKind::Min,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.value, AggregateValue::Min(None));
    }

    #[tokio::test]
    async fn filter_keeps_rows_whose_synthetic_seq_matches() {
        use crate::adapter::net::behavior::predicate::Predicate;
        use crate::adapter::net::behavior::tag::{TagKey, TaxonomyAxis};

        let chain = 0xCAFE;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(chain, SeqNum(1), b"p-1".to_vec());
        reader.append(chain, SeqNum(2), b"p-2".to_vec());
        reader.append(chain, SeqNum(3), b"p-3".to_vec());
        let executor = LocalMeshQueryExecutor::new(reader);

        // Predicate: seq == "2" (string match via synthetic tag).
        let predicate = Predicate::Equals {
            key: TagKey {
                axis: TaxonomyAxis::Dataforts,
                key: "seq".to_string(),
            },
            value: "2".to_string(),
        }
        .to_wire();
        let plan = atomic_plan(OperatorPlan::Filter {
            input: Box::new(OperatorNode {
                operator: OperatorPlan::BetweenRead {
                    origin: chain,
                    start: SeqNum(1),
                    end: SeqNum(10),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            }),
            predicate,
        });

        let running = executor.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, SeqNum(2));
        assert_eq!(rows[0].payload, b"p-2");
    }

    // BUG_AUDIT_2026_11_14 MDB-06: a payload field named like an
    // intrinsic does not shadow it, and the tag and metadata surfaces
    // agree. Envelope seq 42 with payload `{"seq":1}`: pre-fix a tag
    // predicate `seq == 1` matched (the payload's value rode along as
    // a second tag) while a metadata predicate `seq == 42` did not
    // (the payload's value overwrote the metadata entry).
    #[test]
    fn filter_payload_field_cannot_shadow_intrinsic_seq() {
        use crate::adapter::net::behavior::predicate::Predicate;
        use crate::adapter::net::behavior::tag::{TagKey, TaxonomyAxis};

        let row = json_row(0xCAFE, 42, r#"{"seq":1,"origin":"payload"}"#);
        let tag_eq = |key: &str, value: &str| {
            Predicate::Equals {
                key: TagKey {
                    axis: TaxonomyAxis::Dataforts,
                    key: key.to_string(),
                },
                value: value.to_string(),
            }
            .to_wire()
        };
        let meta_eq = |key: &str, value: &str| Predicate::metadata_equals(key, value).to_wire();
        let keeps = |wire| !execute_filter(vec![row.clone()], &wire).unwrap().is_empty();

        assert!(keeps(tag_eq("seq", "42")), "tag seq == envelope seq");
        assert!(keeps(meta_eq("seq", "42")), "metadata seq == envelope seq");
        assert!(
            !keeps(tag_eq("seq", "1")),
            "tag seq must not see the payload"
        );
        assert!(
            !keeps(meta_eq("seq", "1")),
            "metadata seq must not see the payload"
        );
        assert!(keeps(meta_eq("origin", "000000000000cafe")));
        assert!(!keeps(tag_eq("origin", "payload")));
        assert!(!keeps(meta_eq("origin", "payload")));
    }

    #[tokio::test]
    async fn filter_numeric_at_least_on_seq_keeps_upper_rows() {
        use crate::adapter::net::behavior::predicate::Predicate;
        use crate::adapter::net::behavior::tag::{TagKey, TaxonomyAxis};

        let chain = 0xCAFE;
        let reader = Arc::new(InMemoryChainReader::default());
        for s in 1..=5u64 {
            reader.append(chain, SeqNum(s), format!("p-{s}").into_bytes());
        }
        let executor = LocalMeshQueryExecutor::new(reader);

        let predicate = Predicate::NumericAtLeast {
            key: TagKey {
                axis: TaxonomyAxis::Dataforts,
                key: "seq".to_string(),
            },
            threshold: 3.0,
        }
        .to_wire();
        let plan = atomic_plan(OperatorPlan::Filter {
            input: Box::new(OperatorNode {
                operator: OperatorPlan::BetweenRead {
                    origin: chain,
                    start: SeqNum(1),
                    end: SeqNum(10),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            }),
            predicate,
        });

        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        let seqs: Vec<u64> = rows.iter().map(|r| r.seq.0).collect();
        assert_eq!(seqs, vec![3, 4, 5]);
    }

    #[tokio::test]
    async fn filter_on_flat_json_payload_field_keeps_matching_rows() {
        use crate::adapter::net::behavior::predicate::Predicate;
        use crate::adapter::net::behavior::tag::{TagKey, TaxonomyAxis};

        let chain = 0xC0DE;
        let reader = Arc::new(InMemoryChainReader::default());
        // Rows carry JSON payloads with a "severity" field.
        reader.append(chain, SeqNum(1), br#"{"severity":"low"}"#.to_vec());
        reader.append(chain, SeqNum(2), br#"{"severity":"high"}"#.to_vec());
        reader.append(
            chain,
            SeqNum(3),
            br#"{"severity":"high","other":"x"}"#.to_vec(),
        );
        reader.append(chain, SeqNum(4), b"not-json".to_vec());
        let executor = LocalMeshQueryExecutor::new(reader);

        let predicate = Predicate::Equals {
            key: TagKey {
                axis: TaxonomyAxis::Dataforts,
                key: "severity".to_string(),
            },
            value: "high".to_string(),
        }
        .to_wire();
        let plan = atomic_plan(OperatorPlan::Filter {
            input: Box::new(OperatorNode {
                operator: OperatorPlan::BetweenRead {
                    origin: chain,
                    start: SeqNum(1),
                    end: SeqNum(10),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            }),
            predicate,
        });
        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        // Rows 2 + 3 match; row 1 has severity=low (no), row 4
        // is non-JSON (predicate fails silently).
        let seqs: Vec<u64> = rows.iter().map(|r| r.seq.0).collect();
        assert_eq!(seqs, vec![2, 3]);
    }

    #[test]
    fn join_key_field_origin_canonicalizes_to_intrinsic_encoding() {
        // Regression: pre-fix, `JoinKeyMode::Field("origin")`
        // hashed on the 16-char hex string while
        // `JoinKeyMode::Origin` hashed on 8 raw LE bytes. Probe
        // tables built under those two modes wouldn't cross-
        // correlate even though they encode the same concept.
        // The planner already rewrites `Field("origin")` to
        // `Origin`, but a hand-rolled OperatorPlan in tests (or
        // a future planner path emitting Field directly) would
        // hit the divergence. try_encode_join_key now canon-
        // icalizes Field("origin") / Field("seq") /
        // Field("origin,seq") to the intrinsic encoding.
        let row = ResultRow {
            origin: 0xABCD_EF01_DEAD_BEEF,
            seq: SeqNum(42),
            payload: Vec::new(),
        };
        assert_eq!(
            try_encode_join_key(&row, &JoinKeyMode::Origin),
            try_encode_join_key(&row, &JoinKeyMode::Field("origin".to_string())),
        );
        assert_eq!(
            try_encode_join_key(&row, &JoinKeyMode::Seq),
            try_encode_join_key(&row, &JoinKeyMode::Field("seq".to_string())),
        );
        assert_eq!(
            try_encode_join_key(&row, &JoinKeyMode::OriginSeq),
            try_encode_join_key(&row, &JoinKeyMode::Field("origin,seq".to_string())),
        );
    }

    // ------------------------------------------------------------------
    // Test-gap fillers (pass-2 NEW-m4 follow-up)
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn filter_matches_unicode_payload_value() {
        // Pin: predicate values with multi-byte UTF-8 round-trip
        // through `synthetic_row_view` + the predicate evaluator
        // without normalization or truncation. Specifically uses
        // a CJK string + a combining-character grapheme cluster +
        // an emoji ZWJ sequence so any byte / char / grapheme
        // confusion shows up.
        use crate::adapter::net::behavior::predicate::Predicate;
        use crate::adapter::net::behavior::tag::{TagKey, TaxonomyAxis};

        let chain = 0xC0DE;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(chain, SeqNum(1), r#"{"user":"日本語"}"#.as_bytes().to_vec());
        reader.append(chain, SeqNum(2), r#"{"user":"café"}"#.as_bytes().to_vec());
        reader.append(chain, SeqNum(3), r#"{"user":"👨‍👩‍👧‍👦"}"#.as_bytes().to_vec());
        reader.append(chain, SeqNum(4), br#"{"user":"plain"}"#.to_vec());
        let executor = LocalMeshQueryExecutor::new(reader);

        let predicate = Predicate::Equals {
            key: TagKey {
                axis: TaxonomyAxis::Dataforts,
                key: "user".to_string(),
            },
            value: "日本語".to_string(),
        }
        .to_wire();
        let plan = atomic_plan(OperatorPlan::Filter {
            input: Box::new(OperatorNode {
                operator: OperatorPlan::BetweenRead {
                    origin: chain,
                    start: SeqNum(1),
                    end: SeqNum(10),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            }),
            predicate,
        });
        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        let seqs: Vec<u64> = rows.iter().map(|r| r.seq.0).collect();
        assert_eq!(seqs, vec![1]);
    }

    #[tokio::test]
    async fn aggregate_percentile_singleton_returns_the_only_value() {
        // Pin: nearest-rank percentile over a 1-row input is a
        // classic off-by-one edge — `floor(p * (n - 1))` with
        // `n == 1` is always 0 regardless of `p`, so the result
        // is the only value. Tested across the full p range so a
        // regression that special-cased singleton wrong (e.g.
        // returning `None` for non-zero p) trips immediately.
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, NumericReductionKind,
        };

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(chain, SeqNum(42), vec![]);
        let executor = LocalMeshQueryExecutor::new(reader);

        for p in [0.0, 0.25, 0.5, 0.9, 1.0] {
            let plan = ExecutionPlan {
                root: OperatorNode {
                    operator: OperatorPlan::AggregateReduction {
                        input: Box::new(OperatorNode {
                            operator: OperatorPlan::BetweenRead {
                                origin: chain,
                                start: SeqNum(1),
                                end: SeqNum(100),
                            },
                            target_nodes: vec![],
                            cost: CostEstimate::default(),
                        }),
                        group_by: None,
                        field_path: "seq".to_string(),
                        kind: NumericReductionKind::Percentile { p },
                    },
                    target_nodes: vec![],
                    cost: CostEstimate::default(),
                },
                total_cost: CostEstimate::default(),
            };
            let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
                .await
                .into_iter()
                .map(|r| r.unwrap())
                .collect();
            assert_eq!(rows.len(), 1, "p={p} should produce one bucket");
            let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
            assert_eq!(
                decoded.value,
                AggregateValue::Percentile(Some(42.0)),
                "singleton at p={p} must return the only value",
            );
        }
    }

    #[tokio::test]
    async fn aggregate_avg_singleton_returns_the_only_value() {
        // Same singleton edge for `Avg`. Numerically `sum / count
        // == value / 1 == value`; pin so a future divide-by-zero
        // guard that bails too early can't reintroduce a None.
        use crate::adapter::net::behavior::meshdb::planner::CostEstimate;
        use crate::adapter::net::behavior::meshdb::query::{
            AggregateRowPayload, AggregateValue, NumericAggregateKind,
        };

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(chain, SeqNum(7), vec![]);
        let executor = LocalMeshQueryExecutor::new(reader);

        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateNumeric {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(100),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                    field_path: "seq".to_string(),
                    kind: NumericAggregateKind::Avg,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.value, AggregateValue::Avg(Some(7.0)));
    }

    #[tokio::test]
    async fn aggregate_count_with_empty_input_group_by_origin_returns_zero_rows() {
        // Pin: `group_by` distinct from `None` over empty input
        // produces zero rows (not one zero-count row). The
        // `None` case has its own existing pin
        // (`aggregate_count_empty_input_returns_zero`); this is
        // the symmetric assertion that groups don't fabricate
        // empty buckets.
        use crate::adapter::net::behavior::meshdb::planner::{CostEstimate, JoinKeyMode};

        let chain = 0xAA;
        let reader = Arc::new(InMemoryChainReader::default());
        let executor = LocalMeshQueryExecutor::new(reader);

        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateCount {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(100),
                        },
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    }),
                    group_by: Some(JoinKeyMode::Origin),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let rows: Vec<ResultRow> = collect_rows(executor.execute(plan).await.unwrap().rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert!(
            rows.is_empty(),
            "group_by over empty input must not fabricate buckets; got {} row(s)",
            rows.len()
        );
    }
}
