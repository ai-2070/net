//! `FederatedMeshQueryExecutor` — fans out atomic operators to
//! remote `target_nodes` over a pluggable [`MeshDbTransport`].
//!
//! Two transport impls ship in v0.16: the in-process
//! [`LoopbackTransport`] for substrate-side integration tests,
//! and the real-wire
//! [`MeshDbWireTransport`](super::transport::MeshDbWireTransport)
//! that rides `SUBPROTOCOL_MESHDB` on the mesh's existing
//! encrypted Net session. Call
//! [`enable_meshdb_on_mesh`](super::transport::enable_meshdb_on_mesh)
//! to install the dispatcher + transport on a live `MeshNode`.
//!
//! # Routing
//!
//! The planner produces an [`ExecutionPlan`] whose root
//! `target_nodes` are proximity-ordered (RTT-asc, lex-NodeId
//! tiebreak). The federated executor walks them in order and
//! tries the first; on [`TransportError`] it falls back to the
//! next. When all targets fail, it surfaces
//! [`MeshError::ExecutorError`] carrying the last error and the
//! id of the last target tried.
//!
//! When `target_nodes` is empty (a legal "no holders" result
//! from the planner), the federated executor emits an empty row
//! stream — matching the local executor's behavior for the
//! same condition.
//!
//! # Cancellation
//!
//! [`QueryHandle::cancel`] is cooperative: the federated
//! executor's row-translation task checks the cancel flag
//! between responses and emits [`MeshError::QueryCancelled`].
//! Composite operators (HashJoin / Aggregate* / Window /
//! Filter) share one outer handle across their recursive
//! sub-fetches AND wrap their materialized output streams in
//! the cancel-aware adapter, so a single
//! [`QueryHandle::cancel`] propagates through every nested
//! stage rather than being a no-op on the outer materialized
//! iterator. Out-of-band cancellation to the remote executor
//! (so the remote can free its resources) lands in a later
//! slice; Phase B-4 ships the local-side cancellation only.

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::Stream;
use futures::StreamExt;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use super::error::MeshError;
use super::executor::{ExecuteOptions, MeshQueryExecutor, QueryHandle, ResultStream, RunningQuery};
use super::planner::{ExecutionPlan, OperatorPlan};
use super::protocol::{MeshDbRequest, MeshDbResponse};
use super::query::ResultRow;

/// Stream of responses returned by a [`MeshDbTransport`]. Pinned
/// + boxed so the transport trait is object-safe.
pub type ResponseStream = Pin<Box<dyn Stream<Item = MeshDbResponse> + Send>>;

/// Errors surfaced by a [`MeshDbTransport`]. The federated
/// executor uses [`Self::NoRoute`] as its failover signal —
/// any [`Other`](TransportError::Other) is bubbled up unchanged
/// inside [`MeshError::ExecutorError`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TransportError {
    /// No route to the target node. Used by the federated
    /// executor to fall back to the next target.
    #[error("no route to node {0:#x}")]
    NoRoute(u64),
    /// Any other transport-layer failure (connection reset,
    /// timeout, framing error, etc).
    #[error("transport error: {0}")]
    Other(String),
    /// The request was sent but the node sent nothing back within
    /// the executor's response timeout: it is down, overloaded, on
    /// another MeshDB wire version (which drops the frame), or has
    /// no server. The federated executor falls back to the next
    /// target on it, as on [`Self::NoRoute`].
    #[error("node {node:#x} sent no response within {after:?}")]
    NoResponse {
        /// The node that stayed silent.
        node: u64,
        /// How long the executor waited.
        after: std::time::Duration,
    },
}

/// How long the federated executor waits for a remote node's first
/// response, and then between responses, before it gives up on the
/// node (BUG_AUDIT_2026_11_14 MDB-09 review). Without a bound, a
/// node that never answers (another wire version drops the request
/// without a reply) left the query waiting forever. A server
/// materializes an atomic read before its first batch, and a read is
/// bounded at 256 MiB, so 30 s is far past a healthy answer. Set it
/// per executor with [`FederatedMeshQueryExecutor::with_response_timeout`].
pub const DEFAULT_RESPONSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Pluggable transport for cross-node MeshDB queries.
///
/// Decouples the federated executor from the mesh's
/// subprotocol dispatch so integration tests can drive the
/// executor in-process via [`LoopbackTransport`].
#[async_trait]
pub trait MeshDbTransport: Send + Sync {
    /// Send a request to `node` and return a response stream.
    /// The stream terminates after the first
    /// [`MeshDbResponse::End`] / [`MeshDbResponse::Error`] /
    /// final-flagged batch.
    async fn send(
        &self,
        node: u64,
        request: MeshDbRequest,
    ) -> Result<ResponseStream, TransportError>;
}

/// Federated executor — fans atomic operators out to
/// `target_nodes` via the transport.
///
/// Like the local executor, optionally holds a Phase F cache
/// alongside a capability-version closure for pull-invalidation.
/// Phase F locked decision: only top-level plans cache —
/// sub-plan caching (Aggregate inner, HashJoin sides) is
/// deferred until profiling justifies the bookkeeping.
pub struct FederatedMeshQueryExecutor<T: MeshDbTransport> {
    transport: Arc<T>,
    cache: Option<Arc<dyn super::cache::ResultCache>>,
    capability_version: Option<Arc<dyn Fn() -> u64 + Send + Sync>>,
    /// See [`DEFAULT_RESPONSE_TIMEOUT`].
    response_timeout: std::time::Duration,
}

/// Process-global counter feeding every federated executor's
/// `call_id`s. The wire contract
/// (`MeshDbRequest::Execute.call_id`) is "unique per (caller,
/// executor) pair while in-flight"; a per-executor counter
/// alone fails that contract when two federated executors on
/// the same host hit a shared remote. A single process-global
/// counter trivially satisfies uniqueness across every
/// federated executor in the caller process while preserving
/// the executor's lifetime-independent monotonic property the
/// LoopbackTransport relies on.
static FEDERATED_CALL_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

impl<T: MeshDbTransport> FederatedMeshQueryExecutor<T> {
    /// Construct a cache-less federated executor.
    pub fn new(transport: Arc<T>) -> Self {
        Self {
            transport,
            cache: None,
            capability_version: None,
            response_timeout: DEFAULT_RESPONSE_TIMEOUT,
        }
    }

    /// Construct a cache-aware federated executor. Same
    /// pull-invalidation semantics as
    /// [`super::executor::LocalMeshQueryExecutor::with_cache`].
    pub fn with_cache(
        transport: Arc<T>,
        cache: Arc<dyn super::cache::ResultCache>,
        capability_version: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> Self {
        Self {
            transport,
            cache: Some(cache),
            capability_version: Some(capability_version),
            response_timeout: DEFAULT_RESPONSE_TIMEOUT,
        }
    }

    /// Wait at most `timeout` for a remote node's first response
    /// (then the next target is tried) and between its later
    /// responses (then the query fails with
    /// [`MeshError::ExecutorError`] naming the node). Default
    /// [`DEFAULT_RESPONSE_TIMEOUT`].
    pub fn with_response_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.response_timeout = timeout;
        self
    }

    /// Mint a process-unique `call_id` for a new federated
    /// query. Drawn from a single static counter shared by
    /// every federated executor in this process, so no two
    /// in-flight calls can collide at a shared remote
    /// demultiplexer.
    fn allocate_id(&self) -> u64 {
        FEDERATED_CALL_ID_COUNTER.fetch_add(1, Ordering::Relaxed)
    }
}

#[async_trait]
impl<T: MeshDbTransport + 'static> MeshQueryExecutor for FederatedMeshQueryExecutor<T> {
    async fn execute_with(
        &self,
        plan: ExecutionPlan,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        // One outer handle is allocated here and threaded
        // through every sub-fetch + final stream wrapper so
        // `handle.cancel()` short-circuits the whole tree.
        let handle = QueryHandle::new(self.allocate_id());

        // Cache fast path. Top-level plans only; sub-plan
        // recursion below this point bypasses caching.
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
                // miss (BUG_AUDIT_2026_11_14 MDB-07); the re-run
                // below replaces it.
                if let Some(cached) = cache
                    .get(&key)
                    .filter(|c| c.is_fresh_for(options.cache_policy))
                {
                    let rows = super::executor::stream_from_shared(cached.rows, handle.clone());
                    return Ok(RunningQuery { handle, rows });
                }
                // Miss. Run the actual federated path with
                // caching temporarily disabled (so the recursive
                // sub-plan executes don't try to cache too), then
                // drain + cache the top-level rows.
                let drained = self
                    .execute_uncached_with_handle(plan.clone(), handle.clone(), options)
                    .await?;
                let collected: Arc<[ResultRow]> = drain_rows(drained.rows).await?.into();
                if handle.is_cancelled() {
                    return Err(MeshError::QueryCancelled);
                }
                cache.insert(
                    key,
                    super::cache::CachedResult::new(
                        Arc::clone(&collected),
                        std::time::Instant::now(),
                        options.cache_policy,
                    ),
                );
                let rows = super::executor::stream_from_shared(collected, handle.clone());
                return Ok(RunningQuery { handle, rows });
            }
            // Encode bypass — fall through.
        }
        self.execute_uncached_with_handle(plan, handle, options)
            .await
    }
}

impl<T: MeshDbTransport + 'static> FederatedMeshQueryExecutor<T> {
    /// Execute the plan threading the caller-supplied outer
    /// [`QueryHandle`] through every sub-fetch and through the
    /// returned row stream. This is the cancellation-correct
    /// path: the outer handle's cancel flag short-circuits
    /// inner stages between awaits and per-row in the
    /// materialized output streams.
    async fn execute_uncached_with_handle(
        &self,
        plan: ExecutionPlan,
        handle: QueryHandle,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        if handle.is_cancelled() {
            return Err(MeshError::QueryCancelled);
        }
        // An aggregate over one read runs where the data is: its groups
        // come back instead of every row.
        if let Some(targets) = aggregate_targets(&plan.root) {
            let pushed = self
                .dispatch(plan.clone(), targets, handle.clone(), options)
                .await?;
            match drain_rows(pushed.rows).await {
                // Its executor takes reads only. Fetch the rows.
                Err(MeshError::PlannerError { .. }) => {}
                Err(e) => return Err(e),
                Ok(rows) => {
                    let rows = rows.into_iter().map(Ok).collect();
                    let rows = stream_results_cancellable(rows, handle.clone());
                    return Ok(RunningQuery { handle, rows });
                }
            }
        }
        // Phase B-4 scope: atomic root operators dispatch to
        // remote target_nodes. LineageEmit is a planner-only
        // leaf (walk happened at plan time, no remote work);
        // emit its entries locally. Composite operators surface
        // synchronously, mirroring the local executor.
        match &plan.root.operator {
            OperatorPlan::AtRead { .. }
            | OperatorPlan::BetweenRead { .. }
            | OperatorPlan::LatestRead { .. } => {}
            OperatorPlan::LineageEmit { entries, .. } => {
                use super::query::SeqNum;
                let rows_vec: Vec<Result<ResultRow, MeshError>> = entries
                    .iter()
                    .map(|entry| {
                        Ok(ResultRow {
                            origin: entry.origin,
                            seq: entry.tip_seq.unwrap_or(SeqNum(0)),
                            payload: Vec::new(),
                        })
                    })
                    .collect();
                let rows = stream_results_cancellable(rows_vec, handle.clone());
                return Ok(RunningQuery { handle, rows });
            }
            OperatorPlan::HashJoin { .. } => {
                return self
                    .execute_hash_join_federated(plan, handle, options)
                    .await;
            }
            OperatorPlan::AggregateCount { .. } => {
                return self
                    .execute_aggregate_count_federated(plan, handle, options)
                    .await;
            }
            OperatorPlan::AggregateNumeric { .. } => {
                return self
                    .execute_aggregate_numeric_federated(plan, handle, options)
                    .await;
            }
            OperatorPlan::AggregateReduction { .. } | OperatorPlan::AggregateDistinct { .. } => {
                return self
                    .execute_aggregate_e4_federated(plan, handle, options)
                    .await;
            }
            OperatorPlan::Window { .. } => {
                return self.execute_window_federated(plan, handle, options).await;
            }
            OperatorPlan::Filter { .. } => {
                return self.execute_filter_federated(plan, handle, options).await;
            }
            OperatorPlan::NotYetImplemented { detail, .. } => {
                return Err(MeshError::PlannerError {
                    detail: format!("operator not yet implemented: {detail}"),
                });
            }
        }

        let targets = plan.root.target_nodes.clone();
        self.dispatch(plan, targets, handle, options).await
    }

    /// Have one of `targets` run the whole `plan`, the first that answers.
    async fn dispatch(
        &self,
        plan: ExecutionPlan,
        targets: Vec<u64>,
        handle: QueryHandle,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        // Empty targets: legal "no holders" result. Emit an
        // empty stream (matches the local executor's behavior
        // for an unknown chain).
        if targets.is_empty() {
            let rows: ResultStream = Box::pin(futures::stream::empty());
            return Ok(RunningQuery { handle, rows });
        }

        // Try each target in proximity order. A target that cannot be
        // reached, or that sends nothing back within the response
        // timeout, is skipped for the next (MDB-09 review: a silent
        // target used to hold the query forever, and with no error
        // the next target was never tried).
        let mut response_stream = None;
        let mut last_attempted: u64 = targets[0];
        let mut last_err: Option<TransportError> = None;
        for &target in &targets {
            if handle.is_cancelled() {
                return Err(MeshError::QueryCancelled);
            }
            last_attempted = target;
            // A wire call id per atomic request, not the query
            // handle's id (BUG_AUDIT_2026_11_14 MDB-01): a composite
            // plan runs several atomic leaves concurrently under one
            // shared handle, and the wire transport refuses a call id
            // already in flight. A fresh one per attempt, too, so a
            // late answer from a target given up on cannot be taken
            // for the next target's. The caller's options ride the
            // request, so the server runs the leaf with them
            // (BUG_AUDIT_2026_11_14 MDB-09).
            let request = MeshDbRequest::Execute {
                call_id: self.allocate_id(),
                plan: plan.clone(),
                options,
            };
            let mut stream = match self.transport.send(target, request).await {
                Ok(s) => s,
                Err(err) => {
                    last_err = Some(err);
                    continue;
                }
            };
            match tokio::time::timeout(self.response_timeout, stream.next()).await {
                Ok(first) => {
                    // Put the first response back in front of the rest.
                    let rest: ResponseStream = Box::pin(futures::stream::iter(first).chain(stream));
                    response_stream = Some((target, rest));
                    break;
                }
                Err(_) => {
                    last_err = Some(TransportError::NoResponse {
                        node: target,
                        after: self.response_timeout,
                    });
                    continue;
                }
            }
        }

        let (target, response_stream) = match response_stream {
            Some(s) => s,
            None => {
                let detail = last_err
                    .map(|e| format!("all targets failed; last error: {e}"))
                    .unwrap_or_else(|| "no targets reachable".to_string());
                return Err(MeshError::ExecutorError {
                    node: last_attempted,
                    detail,
                });
            }
        };

        let rows = translate_responses(
            response_stream,
            handle.clone(),
            target,
            self.response_timeout,
        );
        Ok(RunningQuery { handle, rows })
    }
}

impl<T: MeshDbTransport + 'static> FederatedMeshQueryExecutor<T> {
    /// Phase D-1 federated hash-join: fetch both sides
    /// through the transport (recurse on this executor),
    /// hash-join locally. Supports all four [`JoinKind`]s.
    async fn execute_hash_join_federated(
        &self,
        plan: ExecutionPlan,
        handle: QueryHandle,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        use super::planner::CostEstimate;

        let OperatorPlan::HashJoin {
            left,
            right,
            key_mode,
            kind,
            strategy,
            ..
        } = plan.root.operator
        else {
            unreachable!("execute_hash_join_federated dispatched on non-HashJoin");
        };

        // Fetch each side through the federated executor so
        // atomic leaves still dispatch via the transport. The
        // shared handle is threaded into both sub-fetches so a
        // cancel on the outer handle aborts both before the
        // local hash-join runs.
        //
        // Per meshdb perf #195 — pre-fix the two sub-fetches were
        // awaited sequentially (left, then right), serializing two
        // independent network round-trips. `tokio::try_join!` polls
        // both futures on the current task and resolves when both
        // complete, halving the wall-clock latency of every
        // federated hash-join over remote-on-remote sources (e.g.
        // 50 ms + 50 ms RTT → 50 ms wall). The cancel-recheck
        // between the two sequential awaits collapses naturally:
        // `try_join!` short-circuits on the first error from either
        // side, and the post-join `is_cancelled()` check (below)
        // still aborts before the local hash-join runs.
        let (left_running, right_running) = tokio::try_join!(
            Box::pin(self.execute_uncached_with_handle(
                ExecutionPlan {
                    root: *left,
                    total_cost: CostEstimate::default(),
                },
                handle.clone(),
                options,
            )),
            Box::pin(self.execute_uncached_with_handle(
                ExecutionPlan {
                    root: *right,
                    total_cost: CostEstimate::default(),
                },
                handle.clone(),
                options,
            )),
        )?;
        if handle.is_cancelled() {
            return Err(MeshError::QueryCancelled);
        }

        // Both at once: a server sends only as much as its caller has read,
        // and gives a caller that reads nothing up after a minute.
        let (left_rows, right_rows) = tokio::try_join!(
            drain_rows(left_running.rows),
            drain_rows(right_running.rows)
        )?;
        if handle.is_cancelled() {
            return Err(MeshError::QueryCancelled);
        }

        // The local executor's join, not a copy of it: one
        // implementation keeps both paths' outer-join semantics the
        // same (BUG_AUDIT_2026_11_14 MDB-04).
        let joined = super::executor::join_rows(
            left_rows,
            right_rows,
            &key_mode,
            kind,
            strategy,
            "broadcast-hash-federated",
        )?;
        let out: Vec<Result<ResultRow, MeshError>> = joined.into_iter().map(Ok).collect();

        let rows = stream_results_cancellable(out, handle.clone());
        Ok(RunningQuery { handle, rows })
    }
}

impl<T: MeshDbTransport + 'static> FederatedMeshQueryExecutor<T> {
    /// Phase E-2 federated row filter: fetch the inner sub-plan
    /// via the transport, evaluate the predicate against each
    /// row's synthetic view locally.
    async fn execute_filter_federated(
        &self,
        plan: ExecutionPlan,
        handle: QueryHandle,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        use super::planner::CostEstimate;
        use crate::adapter::net::behavior::predicate::EvalContext;

        let OperatorPlan::Filter { input, predicate } = plan.root.operator else {
            unreachable!("execute_filter_federated dispatched on non-Filter");
        };

        let inner = Box::pin(self.execute_uncached_with_handle(
            ExecutionPlan {
                root: *input,
                total_cost: CostEstimate::default(),
            },
            handle.clone(),
            options,
        ))
        .await?;
        let rows = drain_rows(inner.rows).await?;
        if handle.is_cancelled() {
            return Err(MeshError::QueryCancelled);
        }

        let pred = predicate
            .into_predicate()
            .map_err(|e| MeshError::PlannerError {
                detail: format!("Filter predicate rebuild failed: {e:?}"),
            })?;

        let mut out: Vec<Result<ResultRow, MeshError>> = Vec::with_capacity(rows.len());
        for row in rows {
            let (tags, metadata) = super::row::synthetic_row_view(&row);
            let ctx = EvalContext::new(&tags, &metadata);
            if pred.evaluate(&ctx) {
                out.push(Ok(row));
            }
        }

        let rows = stream_results_cancellable(out, handle.clone());
        Ok(RunningQuery { handle, rows })
    }

    /// Phase E-5 federated tumbling window. Fetches the inner
    /// sub-plan via the transport, then buckets locally.
    async fn execute_window_federated(
        &self,
        plan: ExecutionPlan,
        handle: QueryHandle,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        use super::executor::execute_window;
        use super::planner::CostEstimate;

        let OperatorPlan::Window { input, spec } = plan.root.operator else {
            unreachable!("execute_window_federated dispatched on non-Window");
        };
        let inner = Box::pin(self.execute_uncached_with_handle(
            ExecutionPlan {
                root: *input,
                total_cost: CostEstimate::default(),
            },
            handle.clone(),
            options,
        ))
        .await?;
        let rows = drain_rows(inner.rows).await?;
        if handle.is_cancelled() {
            return Err(MeshError::QueryCancelled);
        }
        let output_rows = execute_window(rows, &spec)?;

        let out: Vec<Result<ResultRow, MeshError>> = output_rows.into_iter().map(Ok).collect();
        let rows = stream_results_cancellable(out, handle.clone());
        Ok(RunningQuery { handle, rows })
    }

    /// Phase E-4 federated reduction / distinct aggregate.
    /// Fetches the inner sub-plan via the transport, then
    /// reduces locally with the same routine the local
    /// executor uses.
    async fn execute_aggregate_e4_federated(
        &self,
        plan: ExecutionPlan,
        handle: QueryHandle,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        use super::executor::{
            execute_aggregate_distinct, execute_aggregate_reduction, AGGREGATE_MEMORY_BYTES,
        };
        use super::planner::CostEstimate;

        let output_rows = match plan.root.operator {
            OperatorPlan::AggregateReduction {
                input,
                group_by,
                field_path,
                kind,
            } => {
                let inner = Box::pin(self.execute_uncached_with_handle(
                    ExecutionPlan {
                        root: *input,
                        total_cost: CostEstimate::default(),
                    },
                    handle.clone(),
                    options,
                ))
                .await?;
                let rows = drain_rows(inner.rows).await?;
                if handle.is_cancelled() {
                    return Err(MeshError::QueryCancelled);
                }
                execute_aggregate_reduction(
                    &rows,
                    group_by.as_ref(),
                    &field_path,
                    kind,
                    AGGREGATE_MEMORY_BYTES,
                )?
            }
            OperatorPlan::AggregateDistinct {
                input,
                group_by,
                field_path,
            } => {
                let inner = Box::pin(self.execute_uncached_with_handle(
                    ExecutionPlan {
                        root: *input,
                        total_cost: CostEstimate::default(),
                    },
                    handle.clone(),
                    options,
                ))
                .await?;
                let rows = drain_rows(inner.rows).await?;
                if handle.is_cancelled() {
                    return Err(MeshError::QueryCancelled);
                }
                execute_aggregate_distinct(
                    &rows,
                    group_by.as_ref(),
                    &field_path,
                    AGGREGATE_MEMORY_BYTES,
                )?
            }
            _ => unreachable!("execute_aggregate_e4_federated dispatched on wrong operator"),
        };

        let out: Vec<Result<ResultRow, MeshError>> = output_rows.into_iter().map(Ok).collect();
        let rows = stream_results_cancellable(out, handle.clone());
        Ok(RunningQuery { handle, rows })
    }

    /// Phase E-3 federated numeric aggregate (Sum / Avg).
    async fn execute_aggregate_numeric_federated(
        &self,
        plan: ExecutionPlan,
        handle: QueryHandle,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        use super::planner::CostEstimate;

        let OperatorPlan::AggregateNumeric {
            input,
            group_by,
            field_path,
            kind,
        } = plan.root.operator
        else {
            unreachable!("execute_aggregate_numeric_federated dispatched on non-AggregateNumeric");
        };

        let inner = Box::pin(self.execute_uncached_with_handle(
            ExecutionPlan {
                root: *input,
                total_cost: CostEstimate::default(),
            },
            handle.clone(),
            options,
        ))
        .await?;
        let rows = drain_rows(inner.rows).await?;
        if handle.is_cancelled() {
            return Err(MeshError::QueryCancelled);
        }

        // The local executor's accumulator, which also charges each
        // group's entry (BUG_AUDIT_2026_11_14 MDB-10).
        let out: Vec<Result<ResultRow, MeshError>> = super::executor::execute_aggregate_numeric(
            &rows,
            group_by.as_ref(),
            &field_path,
            kind,
            super::executor::AGGREGATE_MEMORY_BYTES,
        )?
        .into_iter()
        .map(Ok)
        .collect();

        let rows_out = stream_results_cancellable(out, handle.clone());
        Ok(RunningQuery {
            handle,
            rows: rows_out,
        })
    }

    /// Phase E-1 federated count aggregate: fetch the inner
    /// sub-plan via the transport, group + count locally.
    async fn execute_aggregate_count_federated(
        &self,
        plan: ExecutionPlan,
        handle: QueryHandle,
        options: ExecuteOptions,
    ) -> Result<RunningQuery, MeshError> {
        use super::planner::CostEstimate;

        let OperatorPlan::AggregateCount { input, group_by } = plan.root.operator else {
            unreachable!("execute_aggregate_count_federated dispatched on non-AggregateCount");
        };

        // Fetch the inner rows via the federated path so atomic
        // leaves still dispatch through the transport.
        let inner = Box::pin(self.execute_uncached_with_handle(
            ExecutionPlan {
                root: *input,
                total_cost: CostEstimate::default(),
            },
            handle.clone(),
            options,
        ))
        .await?;
        let rows = drain_rows(inner.rows).await?;
        if handle.is_cancelled() {
            return Err(MeshError::QueryCancelled);
        }

        // The local executor's accumulator, which also charges each
        // group's entry (BUG_AUDIT_2026_11_14 MDB-10).
        let out: Vec<Result<ResultRow, MeshError>> = super::executor::execute_aggregate_count(
            &rows,
            group_by.as_ref(),
            super::executor::AGGREGATE_MEMORY_BYTES,
        )?
        .into_iter()
        .map(Ok)
        .collect();

        let rows_out = stream_results_cancellable(out, handle.clone());
        Ok(RunningQuery {
            handle,
            rows: rows_out,
        })
    }
}

/// The nodes that can run the aggregate `node` by themselves: those that hold
/// the one range it reads. `None` for any other operator.
///
/// Not over a `Filter`: a predicate cannot be read back from the wire form of
/// a request. A `Filter` or a `Window` is not run remotely either; the latter
/// puts all rows of a bucket in one, which may not fit a response frame.
fn aggregate_targets(node: &super::planner::OperatorNode) -> Option<Vec<u64>> {
    let (OperatorPlan::AggregateCount { input, .. }
    | OperatorPlan::AggregateNumeric { input, .. }
    | OperatorPlan::AggregateReduction { input, .. }
    | OperatorPlan::AggregateDistinct { input, .. }) = &node.operator
    else {
        return None;
    };
    let reads = matches!(
        input.operator,
        OperatorPlan::AtRead { .. }
            | OperatorPlan::BetweenRead { .. }
            | OperatorPlan::LatestRead { .. }
    );
    (reads && !input.target_nodes.is_empty()).then(|| input.target_nodes.clone())
}

/// Maximum bytes a single federated drain will accumulate before
/// surfacing `QueryBudgetExceeded`. Mirrors the hash-join memory
/// budget (`HASH_JOIN_MEMORY_BYTES = 256 MiB`); the federated
/// aggregate and window operators previously drained their inner
/// `ResultStream` into a `Vec<ResultRow>` with no per-call cap, so
/// a remote peer (or a misconfigured federation target) returning
/// millions of rows OOM'd the aggregator before the grouped
/// processing surfaced any output. The cap lands on the consumer
/// side rather than the producer so a misestimating planner can
/// be caught at runtime. The local executor does not keep an
/// aggregate's input at all (it folds it as it is read), and caps
/// what a query does keep from its reader at the same figure
/// ([`super::executor::READ_MEMORY_BYTES`]).
const AGGREGATE_MAX_BYTES: usize = super::executor::AGGREGATE_MEMORY_BYTES as usize;

/// Approximate byte cost of a single `ResultRow`: the payload plus
/// 64 bytes for the fixed-shape header. The local read budget uses
/// the same measure.
fn approximate_row_bytes(row: &ResultRow) -> usize {
    super::executor::approximate_row_bytes(row) as usize
}

/// Drain a [`ResultStream`] into a `Vec<ResultRow>`. Errors
/// short-circuit the drain with the first encountered error.
/// Bounded by [`AGGREGATE_MAX_BYTES`] so a remote peer that
/// returns millions of rows can't OOM the aggregator.
async fn drain_rows(mut s: ResultStream) -> Result<Vec<ResultRow>, MeshError> {
    // Per meshdb perf #206 — pre-size the result Vec to skip the
    // first several `Vec::new() → push → grow-by-doubling`
    // reallocations for the typical query-response size. The
    // upper bound is `AGGREGATE_MAX_BYTES / 64 ≈ 4M rows` which is
    // far too large to allocate eagerly (would burn ~32 MiB just
    // on pointer slots); 128 is the right order of magnitude for
    // the typical federated response and costs ~4 KiB upfront.
    // Larger responses still grow on demand.
    const DRAIN_INITIAL_CAPACITY: usize = 128;
    let mut out = Vec::with_capacity(DRAIN_INITIAL_CAPACITY);
    let mut bytes: usize = 0;
    while let Some(item) = s.next().await {
        let row = item?;
        bytes = bytes.saturating_add(approximate_row_bytes(&row));
        if bytes > AGGREGATE_MAX_BYTES {
            return Err(MeshError::QueryBudgetExceeded {
                metric: super::error::BudgetMetric::MaxBytesScanned,
                used: bytes as u64,
                limit: AGGREGATE_MAX_BYTES as u64,
            });
        }
        out.push(row);
    }
    Ok(out)
}

/// Wrap a materialized `Vec<Result<ResultRow, MeshError>>` in
/// a [`ResultStream`] that re-checks the outer
/// [`QueryHandle`]'s cancel flag at every yield boundary. The
/// federated composite operators (HashJoin / Aggregate* /
/// Window / Filter) materialize their output before returning;
/// without this wrapper, `handle.cancel()` after that point is
/// a no-op against the resulting stream.
fn stream_results_cancellable(
    rows: Vec<Result<ResultRow, MeshError>>,
    handle: QueryHandle,
) -> ResultStream {
    let stream = futures::stream::iter(rows).map(move |item| {
        if handle.is_cancelled() {
            Err(MeshError::QueryCancelled)
        } else {
            item
        }
    });
    Box::pin(stream)
}

/// Translate a [`MeshDbResponse`] stream into the row stream
/// returned by [`MeshQueryExecutor::execute`].
///
/// Spawns a tokio task that pumps the response stream and
/// forwards rows / errors over an mpsc channel. The
/// [`QueryHandle`]'s cancel flag is checked between
/// responses; on cancel, the task emits
/// [`MeshError::QueryCancelled`] and exits. A gap longer than
/// `idle` between responses ends the stream with
/// [`MeshError::ExecutorError`] naming `node`, rather than waiting
/// forever on a peer that stopped answering.
fn translate_responses(
    mut response_stream: ResponseStream,
    handle: QueryHandle,
    node: u64,
    idle: std::time::Duration,
) -> ResultStream {
    let (tx, rx) = mpsc::channel::<Result<ResultRow, MeshError>>(64);
    tokio::spawn(async move {
        loop {
            let response = match tokio::time::timeout(idle, response_stream.next()).await {
                Ok(Some(response)) => response,
                Ok(None) => break,
                Err(_) => {
                    let _ = tx
                        .send(Err(MeshError::ExecutorError {
                            node,
                            detail: format!("no response from the node within {idle:?}"),
                        }))
                        .await;
                    return;
                }
            };
            if handle.is_cancelled() {
                let _ = tx.send(Err(MeshError::QueryCancelled)).await;
                return;
            }
            match response {
                MeshDbResponse::Batch { batch, .. } => {
                    let is_final = batch.r#final;
                    for row in batch.rows {
                        if tx.send(Ok(row)).await.is_err() {
                            return;
                        }
                    }
                    if is_final {
                        return;
                    }
                }
                MeshDbResponse::End { .. } => return,
                MeshDbResponse::Error { error, .. } => {
                    let _ = tx.send(Err(error)).await;
                    return;
                }
            }
        }
        // The stream closed without a terminal frame (End / Error /
        // `final = true` batch). `run_server_call` always terminates a
        // COMPLETE result with a `final = true` batch (it now emits one
        // even when the residual is empty), so reaching here means the
        // stream was TRUNCATED in transport. Surface it as a protocol
        // error rather than masking the lost rows as a clean result.
        let _ = tx
            .send(Err(MeshError::ExecutorError {
                node: 0,
                detail: "transport stream ended before terminal frame".to_string(),
            }))
            .await;
    });
    Box::pin(ReceiverStream::new(rx))
}

/// In-process transport that dispatches requests to a set of
/// [`MeshQueryExecutor`]s registered by `node_id`. Designed
/// for integration tests: lets the federated executor drive
/// multiple local executors without any actual network.
///
/// Behavior:
/// - Registered node → call the local executor, translate
///   its row stream into a [`ResponseStream`].
/// - Unregistered node → [`TransportError::NoRoute`].
/// - Node marked offline via [`Self::set_offline`] →
///   [`TransportError::NoRoute`] (exercises failover).
pub struct LoopbackTransport {
    nodes: parking_lot::RwLock<std::collections::HashMap<u64, LoopbackNode>>,
}

struct LoopbackNode {
    executor: Arc<dyn MeshQueryExecutor>,
    online: bool,
}

impl Default for LoopbackTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl LoopbackTransport {
    /// Construct an empty transport.
    pub fn new() -> Self {
        Self {
            nodes: parking_lot::RwLock::new(std::collections::HashMap::new()),
        }
    }

    /// Register an executor for `node_id`. Replaces any prior
    /// registration. New registrations start online.
    pub fn register(&self, node_id: u64, executor: Arc<dyn MeshQueryExecutor>) {
        self.nodes.write().insert(
            node_id,
            LoopbackNode {
                executor,
                online: true,
            },
        );
    }

    /// Flip a registered node's online state. Offline nodes
    /// surface [`TransportError::NoRoute`] from `send`, so the
    /// federated executor falls back to the next target.
    pub fn set_offline(&self, node_id: u64, offline: bool) {
        if let Some(n) = self.nodes.write().get_mut(&node_id) {
            n.online = !offline;
        }
    }
}

#[async_trait]
impl MeshDbTransport for LoopbackTransport {
    async fn send(
        &self,
        node: u64,
        request: MeshDbRequest,
    ) -> Result<ResponseStream, TransportError> {
        // Snapshot the node lookup so the lock isn't held
        // across the await below.
        let exec = {
            let guard = self.nodes.read();
            let entry = guard.get(&node).ok_or(TransportError::NoRoute(node))?;
            if !entry.online {
                return Err(TransportError::NoRoute(node));
            }
            entry.executor.clone()
        };

        match request {
            // The request's options reach the registered executor, as
            // they reach a wire server's (MDB-09).
            MeshDbRequest::Execute {
                call_id,
                plan,
                options,
            } => {
                let running = exec
                    .execute_with(plan, options)
                    .await
                    .map_err(|e| TransportError::Other(format!("remote execute failed: {e}")))?;
                let stream = row_stream_to_responses(running.rows, call_id);
                Ok(stream)
            }
            MeshDbRequest::Resume { .. } => Err(TransportError::Other(
                "Resume not yet implemented in LoopbackTransport (Phase B-4+)".to_string(),
            )),
            MeshDbRequest::Cancel { .. } | MeshDbRequest::Grant { .. } => {
                // Best-effort: surface as a no-op. The federated
                // executor's local cancel still fires; remote-
                // side cancellation propagation is a later
                // slice.
                let empty: ResponseStream = Box::pin(futures::stream::empty());
                Ok(empty)
            }
        }
    }
}

/// Convert a local executor's row stream into a
/// [`ResponseStream`] of `MeshDbResponse` messages. Each row
/// becomes a one-row [`MeshDbResponse::Batch`]; the stream
/// ends with [`MeshDbResponse::End`] on success or
/// [`MeshDbResponse::Error`] on the first error.
fn row_stream_to_responses(mut rows: ResultStream, call_id: u64) -> ResponseStream {
    use super::protocol::{MeshDbResponse, ResultBatch};
    let (tx, rx) = mpsc::channel::<MeshDbResponse>(64);
    tokio::spawn(async move {
        while let Some(item) = rows.next().await {
            match item {
                Ok(row) => {
                    let resp = MeshDbResponse::Batch {
                        call_id,
                        batch: ResultBatch::chunk(vec![row]),
                    };
                    if tx.send(resp).await.is_err() {
                        return;
                    }
                }
                Err(error) => {
                    let _ = tx.send(MeshDbResponse::Error { call_id, error }).await;
                    return;
                }
            }
        }
        let _ = tx.send(MeshDbResponse::End { call_id }).await;
    });
    Box::pin(ReceiverStream::new(rx))
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::disallowed_methods,
        reason = "test code legitimately uses std::sync::{Mutex,RwLock} for SUT setup; tests have no real poison concern"
    )]
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use super::super::executor::{ChainReader, LocalMeshQueryExecutor};
    use super::super::planner::{CostEstimate, OperatorNode};
    use super::super::query::SeqNum;
    use super::*;

    /// Test-only `ChainReader` backed by an in-memory map.
    /// Lives in this module too (it's also used by the
    /// executor's tests; duplicating keeps each module's
    /// tests self-contained).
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

        fn for_each_in_range(
            &self,
            origin: u64,
            start: SeqNum,
            end: SeqNum,
            visit: &mut dyn FnMut(SeqNum, &[u8]) -> std::ops::ControlFlow<()>,
        ) {
            let chains = self.chains.lock().unwrap();
            let Some(chain) = chains.get(&origin) else {
                return;
            };
            for (seq, payload) in chain.range(start..end) {
                if visit(*seq, payload).is_break() {
                    return;
                }
            }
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

    fn local_executor_with(
        rows: &[(u64, u64, &[u8])],
    ) -> Arc<LocalMeshQueryExecutor<InMemoryChainReader>> {
        let reader = Arc::new(InMemoryChainReader::default());
        for (origin, seq, payload) in rows {
            reader.append(*origin, SeqNum(*seq), payload.to_vec());
        }
        Arc::new(LocalMeshQueryExecutor::new(reader))
    }

    fn plan_latest(origin: u64, target_nodes: Vec<u64>) -> ExecutionPlan {
        ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::LatestRead { origin },
                target_nodes,
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        }
    }

    fn plan_between(origin: u64, start: u64, end: u64, target_nodes: Vec<u64>) -> ExecutionPlan {
        ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::BetweenRead {
                    origin,
                    start: SeqNum(start),
                    end: SeqNum(end),
                },
                target_nodes,
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        }
    }

    async fn collect_rows(rs: ResultStream) -> Vec<Result<ResultRow, MeshError>> {
        rs.collect::<Vec<_>>().await
    }

    #[tokio::test]
    async fn three_node_happy_path_routes_to_first_holder() {
        // Node A holds the chain. The federated executor sends
        // the plan to the first target; rows arrive over the
        // loopback transport.
        let chain = 0xCAFE_BABE_DEAD_BEEF;
        let node_a =
            local_executor_with(&[(chain, 1, b"a-1"), (chain, 2, b"a-2"), (chain, 3, b"a-3")]);
        let node_b = local_executor_with(&[]);
        let node_c = local_executor_with(&[]);

        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, node_a);
        transport.register(0xB, node_b);
        transport.register(0xC, node_c);

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = plan_latest(chain, vec![0xA, 0xB, 0xC]);
        let running = fed.execute(plan).await.unwrap();
        let rows: Vec<_> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, SeqNum(3));
        assert_eq!(rows[0].payload, b"a-3");
    }

    #[tokio::test]
    async fn between_streams_all_rows_through_transport() {
        let chain = 0x01;
        let node = local_executor_with(&[
            (chain, 1, b"p-1"),
            (chain, 2, b"p-2"),
            (chain, 3, b"p-3"),
            (chain, 4, b"p-4"),
        ]);
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xAA, node);

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = plan_between(chain, 1, 5, vec![0xAA]);
        let running = fed.execute(plan).await.unwrap();
        let rows: Vec<_> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        let seqs: Vec<u64> = rows.iter().map(|r| r.seq.0).collect();
        assert_eq!(seqs, vec![1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn failover_skips_offline_target() {
        // First two targets are offline; third holds the data.
        let chain = 0xBEEF;
        let node_a = local_executor_with(&[]);
        let node_b = local_executor_with(&[]);
        let node_c = local_executor_with(&[(chain, 7, b"c-7")]);

        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, node_a);
        transport.register(0xB, node_b);
        transport.register(0xC, node_c);
        transport.set_offline(0xA, true);
        transport.set_offline(0xB, true);

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = plan_latest(chain, vec![0xA, 0xB, 0xC]);
        let running = fed.execute(plan).await.unwrap();
        let rows: Vec<_> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, SeqNum(7));
        assert_eq!(rows[0].payload, b"c-7");
    }

    #[tokio::test]
    async fn all_targets_offline_surfaces_executor_error() {
        let chain = 0xBEEF;
        let node_a = local_executor_with(&[]);
        let node_b = local_executor_with(&[]);
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, node_a);
        transport.register(0xB, node_b);
        transport.set_offline(0xA, true);
        transport.set_offline(0xB, true);

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = plan_latest(chain, vec![0xA, 0xB]);
        let err = fed.execute(plan).await.unwrap_err();
        match err {
            MeshError::ExecutorError { node, detail } => {
                // Last attempted was 0xB.
                assert_eq!(node, 0xB);
                assert!(detail.contains("all targets failed"), "got: {detail}");
            }
            other => panic!("expected ExecutorError, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unregistered_target_falls_through_no_route() {
        // Plan points at a node the transport doesn't know
        // about; falls back to a registered second target.
        let chain = 0xBEEF;
        let node = local_executor_with(&[(chain, 5, b"five")]);
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xB, node);
        // Note: 0xA is NOT registered.

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = plan_latest(chain, vec![0xA, 0xB]);
        let running = fed.execute(plan).await.unwrap();
        let rows: Vec<_> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, SeqNum(5));
    }

    #[tokio::test]
    async fn empty_target_nodes_yields_empty_stream() {
        let transport = Arc::new(LoopbackTransport::new());
        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = plan_latest(0xBEEF, vec![]);
        let running = fed.execute(plan).await.unwrap();
        let rows = collect_rows(running.rows).await;
        assert!(rows.is_empty());
    }

    // Regression for finding #22 (corrected after review): the terminal
    // marker now ALWAYS rides a `final = true` batch — `run_server_call`
    // emits one even when the residual is empty. A complete stream (an
    // intermediate chunk followed by a `final = true` batch) yields all
    // rows and NO error.
    #[tokio::test]
    async fn final_batch_terminates_stream_successfully() {
        use super::super::protocol::ResultBatch;

        let frames = vec![
            MeshDbResponse::Batch {
                call_id: 7,
                batch: ResultBatch::chunk(vec![ResultRow {
                    origin: 0xAA,
                    seq: SeqNum(1),
                    payload: b"r1".to_vec(),
                }]),
            },
            MeshDbResponse::Batch {
                call_id: 7,
                batch: ResultBatch::last(vec![ResultRow {
                    origin: 0xAA,
                    seq: SeqNum(2),
                    payload: b"r2".to_vec(),
                }]),
            },
        ];
        let stream: ResponseStream = Box::pin(futures::stream::iter(frames));
        let handle = QueryHandle::new(1);

        let out = collect_rows(translate_responses(
            stream,
            handle,
            0xA,
            DEFAULT_RESPONSE_TIMEOUT,
        ))
        .await;
        assert_eq!(out.len(), 2, "expected exactly the two rows, got {out:?}");
        assert!(
            out.iter().all(|r| r.is_ok()),
            "a final batch must not synthesize an error: {out:?}"
        );
        let seqs: Vec<u64> = out.into_iter().map(|r| r.unwrap().seq.0).collect();
        assert_eq!(seqs, vec![1, 2]);
    }

    // Review follow-up to #22: a non-final batch followed by a clean
    // stream end (no End / Error / `final = true` frame) is a TRUNCATED
    // stream, not a complete one. The rows that did arrive are
    // forwarded, but the missing terminal MUST surface as an error so a
    // truncated result is never silently mistaken for a full one.
    #[tokio::test]
    async fn truncation_after_non_final_batch_surfaces_error() {
        use super::super::protocol::ResultBatch;

        let frames = vec![MeshDbResponse::Batch {
            call_id: 7,
            batch: ResultBatch::chunk(vec![ResultRow {
                origin: 0xAA,
                seq: SeqNum(1),
                payload: b"r1".to_vec(),
            }]),
        }];
        let stream: ResponseStream = Box::pin(futures::stream::iter(frames));
        let handle = QueryHandle::new(1);

        let out = collect_rows(translate_responses(
            stream,
            handle,
            0xA,
            DEFAULT_RESPONSE_TIMEOUT,
        ))
        .await;
        // The delivered row is forwarded, then a terminal truncation error.
        assert_eq!(
            out.len(),
            2,
            "expected the row plus a truncation error: {out:?}"
        );
        assert!(
            out[0].is_ok(),
            "the delivered row should be forwarded: {out:?}"
        );
        match &out[1] {
            Err(MeshError::ExecutorError { detail, .. }) => {
                assert!(detail.contains("before terminal frame"), "got: {detail}");
            }
            other => panic!("expected truncation ExecutorError, got {other:?}"),
        }
    }

    // Complementary guard: a stream that drops before ANY batch is
    // a genuine premature drop and must still surface the error.
    #[tokio::test]
    async fn premature_drop_before_any_batch_still_errors() {
        // Empty stream: closes without delivering anything.
        let stream: ResponseStream = Box::pin(futures::stream::empty());
        let handle = QueryHandle::new(1);

        let out = collect_rows(translate_responses(
            stream,
            handle,
            0xA,
            DEFAULT_RESPONSE_TIMEOUT,
        ))
        .await;
        assert_eq!(out.len(), 1, "expected a single error frame: {out:?}");
        match &out[0] {
            Err(MeshError::ExecutorError { detail, .. }) => {
                assert!(detail.contains("before terminal frame"), "got: {detail}");
            }
            other => panic!("expected premature-drop ExecutorError, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn not_yet_implemented_surfaces_planner_error_before_transport() {
        let transport = Arc::new(LoopbackTransport::new());
        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::NotYetImplemented {
                    detail: "Join (Phase D)".to_string(),
                    input: None,
                },
                target_nodes: vec![0xA],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let err = fed.execute(plan).await.unwrap_err();
        match err {
            MeshError::PlannerError { detail } => {
                assert!(detail.contains("Join (Phase D)"), "got: {detail}");
            }
            other => panic!("expected PlannerError, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn cancel_before_first_response_short_circuits_stream() {
        let chain = 0xFEED;
        let node =
            local_executor_with(&[(chain, 1, b"p-1"), (chain, 2, b"p-2"), (chain, 3, b"p-3")]);
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, node);

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = plan_between(chain, 1, 4, vec![0xA]);
        let running = fed.execute(plan).await.unwrap();
        running.handle.cancel();
        // Drain — the cancel flag may have been set before any
        // response was pumped, so at least the first item
        // should be QueryCancelled.
        let rows = collect_rows(running.rows).await;
        assert!(
            rows.iter()
                .any(|r| matches!(r, Err(MeshError::QueryCancelled))),
            "expected at least one QueryCancelled, got {rows:?}"
        );
    }

    #[tokio::test]
    async fn lineage_emit_runs_locally_without_transport_dispatch() {
        // LineageEmit is a planner-only leaf; the federated
        // executor must NOT dispatch it to a remote node.
        // Empty transport proves it: if any send happens,
        // we'd surface NoRoute via ExecutorError. Instead,
        // the entries are emitted as rows locally.
        use super::super::planner::{LineageDirection, LineageEntry};

        let transport = Arc::new(LoopbackTransport::new());
        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::LineageEmit {
                    origin: 0xAA,
                    direction: LineageDirection::Forward,
                    entries: vec![
                        LineageEntry {
                            origin: 0xAA,
                            depth: 0,
                            tip_seq: Some(SeqNum(1)),
                        },
                        LineageEntry {
                            origin: 0xBB,
                            depth: 1,
                            tip_seq: None,
                        },
                    ],
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let running = fed.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].origin, 0xAA);
        assert_eq!(rows[0].seq, SeqNum(1));
        assert_eq!(rows[1].origin, 0xBB);
        assert_eq!(rows[1].seq, SeqNum(0));
    }

    #[tokio::test]
    async fn federated_hash_join_fetches_both_sides_and_emits_pairs() {
        use super::super::planner::{CostEstimate, JoinKeyMode};
        use super::super::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        // Two chains, each on a different node. The federated
        // executor dispatches each Between read separately,
        // then hash-joins the results locally.
        let a = 0x111;
        let b = 0x222;
        let node_a = local_executor_with(&[(a, 1, b"a-1"), (a, 2, b"a-2"), (a, 5, b"a-5")]);
        let node_b = local_executor_with(&[(b, 2, b"b-2"), (b, 3, b"b-3"), (b, 5, b"b-5")]);

        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, node_a);
        transport.register(0xB, node_b);

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: a,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![0xA],
                        cost: CostEstimate::default(),
                    }),
                    right: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: b,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![0xB],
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
        let running = fed.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        // Seqs 2 and 5 match across both sides → 2 pairs.
        assert_eq!(rows.len(), 2);
        let mut decoded: Vec<JoinedRowPayload> = rows
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        decoded.sort_by_key(|j| j.left.as_ref().unwrap().seq);
        assert_eq!(decoded[0].left.as_ref().unwrap().payload, b"a-2");
        assert_eq!(decoded[0].right.as_ref().unwrap().payload, b"b-2");
        assert_eq!(decoded[1].left.as_ref().unwrap().payload, b"a-5");
        assert_eq!(decoded[1].right.as_ref().unwrap().payload, b"b-5");
    }

    #[tokio::test]
    async fn federated_left_outer_emits_unmatched_lefts_via_transport() {
        use super::super::planner::{CostEstimate, JoinKeyMode};
        use super::super::query::{JoinKind, JoinedRowPayload};
        use std::time::Duration;

        // Left chain a: seqs 1,2. Right chain b: seq 2.
        // LeftOuter on seq → 1 unmatched + 1 matched.
        let a = 0xAAAA;
        let b = 0xBBBB;
        let node_a = local_executor_with(&[(a, 1, b"a-1"), (a, 2, b"a-2")]);
        let node_b = local_executor_with(&[(b, 2, b"b-2")]);

        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, node_a);
        transport.register(0xB, node_b);

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: a,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![0xA],
                        cost: CostEstimate::default(),
                    }),
                    right: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: b,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![0xB],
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
        let running = fed.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 2);
        let decoded: Vec<JoinedRowPayload> = rows
            .iter()
            .map(|r| postcard::from_bytes(&r.payload).unwrap())
            .collect();
        let matched = decoded.iter().filter(|j| j.right.is_some()).count();
        let unmatched = decoded.iter().filter(|j| j.right.is_none()).count();
        assert_eq!(matched, 1);
        assert_eq!(unmatched, 1);
        // The unmatched-left row must always have left=Some.
        assert!(decoded.iter().all(|j| j.left.is_some()));
    }

    // BUG_AUDIT_2026_11_14 MDB-07, federated path: the federated
    // cache honours the requesting call's TTL too.
    #[tokio::test]
    async fn federated_cache_hit_honours_the_requests_own_ttl() {
        use super::super::cache::{CachePolicy, LruResultCache, ResultCache};
        use super::super::executor::ExecuteOptions;
        use std::time::Duration;

        let a = 0xAAAA;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(a, SeqNum(1), b"v1".to_vec());
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, Arc::new(LocalMeshQueryExecutor::new(reader.clone())));
        let cache: Arc<dyn ResultCache> = Arc::new(LruResultCache::default());
        let fed = FederatedMeshQueryExecutor::with_cache(transport, cache, Arc::new(|| 0));

        let run = |policy| {
            let fed = &fed;
            async move {
                let opts = ExecuteOptions {
                    bypass_cache: false,
                    cache_policy: policy,
                };
                let running = fed
                    .execute_with(plan_between(a, 1, 10, vec![0xA]), opts)
                    .await
                    .unwrap();
                collect_rows(running.rows).await.len()
            }
        };

        assert_eq!(run(CachePolicy::Permanent).await, 1);
        reader.append(a, SeqNum(2), b"v2".to_vec());
        let an_hour = CachePolicy::TimeBound {
            ttl: Duration::from_secs(3600),
        };
        assert_eq!(run(an_hour).await, 1, "a fresh-enough entry is a hit");
        let zero = CachePolicy::TimeBound {
            ttl: Duration::ZERO,
        };
        assert_eq!(run(zero).await, 2, "an entry older than the TTL is a miss");
    }

    // BUG_AUDIT_2026_11_14 MDB-09: a federated `bypass_cache` read
    // bypasses the REMOTE executor's cache too. The remote node here
    // caches; the federated executor does not, so every answer below
    // is the remote's.
    #[tokio::test]
    async fn federated_bypass_cache_reaches_the_remote_cache() {
        use super::super::cache::{CachePolicy, LruResultCache, ResultCache};
        use super::super::executor::ExecuteOptions;

        let a = 0xAAAA;
        let reader = Arc::new(InMemoryChainReader::default());
        reader.append(a, SeqNum(1), b"v1".to_vec());
        let remote_cache = Arc::new(LruResultCache::default());
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(
            0xA,
            Arc::new(LocalMeshQueryExecutor::with_cache(
                reader.clone(),
                remote_cache.clone(),
                Arc::new(|| 0),
            )),
        );
        let fed = FederatedMeshQueryExecutor::new(transport);

        let run = |bypass_cache| {
            let fed = &fed;
            async move {
                let opts = ExecuteOptions {
                    bypass_cache,
                    cache_policy: CachePolicy::Permanent,
                };
                let running = fed
                    .execute_with(plan_latest(a, vec![0xA]), opts)
                    .await
                    .unwrap();
                let rows: Vec<_> = collect_rows(running.rows)
                    .await
                    .into_iter()
                    .map(|r| r.unwrap().seq)
                    .collect();
                rows
            }
        };

        // A bypass read does not fill the remote cache.
        assert_eq!(run(true).await, vec![SeqNum(1)]);
        assert_eq!(
            remote_cache.len(),
            0,
            "a bypass read filled the remote cache"
        );

        // A normal read fills it; the chain then moves on.
        assert_eq!(run(false).await, vec![SeqNum(1)]);
        assert_eq!(remote_cache.len(), 1);
        reader.append(a, SeqNum(2), b"v2".to_vec());

        // The remote holds a stale entry. A bypass read gets the
        // fresh tip, not that entry...
        assert_eq!(
            run(true).await,
            vec![SeqNum(2)],
            "a bypass read was served from the remote cache"
        );
        // ...and leaves the entry as it was: a normal read is still
        // served the stale row, so the bypass read wrote nothing back.
        assert_eq!(
            run(false).await,
            vec![SeqNum(1)],
            "a bypass read wrote back to the remote cache"
        );
    }

    // MDB-09 review: a target that never answers (a peer on another
    // wire version drops the request without a reply) held the query
    // forever, and since its send had succeeded the next target was
    // never tried. Now the first response is awaited for at most the
    // response timeout, then the next target is tried; a single silent
    // target fails with a typed error; and a target that stops
    // answering mid-stream ends the stream with an error.
    #[tokio::test]
    async fn a_silent_target_times_out_and_the_next_is_tried() {
        use super::super::executor::ExecuteOptions;
        use std::time::Duration;

        /// Answers with `first` (if any) and then never again.
        struct Silent {
            first: Option<ResultRow>,
        }
        #[async_trait]
        impl MeshQueryExecutor for Silent {
            async fn execute_with(
                &self,
                _plan: ExecutionPlan,
                _options: ExecuteOptions,
            ) -> Result<RunningQuery, MeshError> {
                let head = futures::stream::iter(self.first.clone().map(Ok));
                Ok(RunningQuery {
                    handle: QueryHandle::new(0),
                    rows: Box::pin(head.chain(futures::stream::pending())),
                })
            }
        }

        let chain = 0xBEEF;
        let row = ResultRow {
            origin: chain,
            seq: SeqNum(1),
            payload: b"c-1".to_vec(),
        };
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, Arc::new(Silent { first: None }));
        transport.register(0xB, local_executor_with(&[(chain, 7, b"b-7")]));
        transport.register(
            0xC,
            Arc::new(Silent {
                first: Some(row.clone()),
            }),
        );
        let fed = FederatedMeshQueryExecutor::new(transport)
            .with_response_timeout(Duration::from_millis(100));
        let bound = Duration::from_secs(5);

        // The silent first target is given up on; the second answers.
        let rows = tokio::time::timeout(bound, async {
            let running = fed.execute(plan_latest(chain, vec![0xA, 0xB])).await;
            collect_rows(running.expect("execute").rows).await
        })
        .await
        .expect("the query waited on a silent target");
        let rows: Vec<_> = rows.into_iter().map(|r| r.unwrap()).collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].payload, b"b-7");

        // With only the silent target, the query fails, typed.
        let alone = tokio::time::timeout(bound, fed.execute(plan_latest(chain, vec![0xA])))
            .await
            .expect("the query waited on a silent target");
        match alone {
            Err(MeshError::ExecutorError { node: 0xA, detail }) => {
                assert!(detail.contains("no response"), "got {detail}")
            }
            other => panic!("expected ExecutorError, got {:?}", other.map(|_| ())),
        }

        // A target that answers once and then stalls ends the stream
        // with an error after the row.
        let rows = tokio::time::timeout(bound, async {
            let running = fed.execute(plan_latest(chain, vec![0xC])).await;
            collect_rows(running.expect("execute").rows).await
        })
        .await
        .expect("the stream waited on a stalled target");
        assert_eq!(rows.len(), 2, "got {rows:?}");
        assert_eq!(rows[0].as_ref().unwrap(), &row);
        assert!(
            matches!(&rows[1], Err(MeshError::ExecutorError { node: 0xC, detail }) if detail.contains("no response")),
            "got {:?}",
            rows[1]
        );
    }

    // MDB-09 review: a peer's options reach the server's cache, so a
    // peer looping `TimeBound { ttl: 0 }` requests used to replace the
    // server's entry for a plan (here a local caller's `Permanent` one)
    // with an already expired one each time, and every local caller
    // missed. The entry now keeps its life and local callers still hit.
    #[tokio::test]
    async fn a_peers_zero_ttl_does_not_evict_the_servers_entry() {
        use super::super::cache::{CachePolicy, LruResultCache};
        use super::super::executor::ExecuteOptions;
        use std::sync::atomic::{AtomicU64, Ordering as AOrdering};
        use std::time::Duration;

        /// Counts the remote's reads, so a local hit is observable.
        struct Counting {
            inner: InMemoryChainReader,
            reads: AtomicU64,
        }
        impl ChainReader for Counting {
            fn read_one(&self, origin: u64, seq: SeqNum) -> Option<Vec<u8>> {
                self.reads.fetch_add(1, AOrdering::SeqCst);
                self.inner.read_one(origin, seq)
            }
            fn for_each_in_range(
                &self,
                origin: u64,
                start: SeqNum,
                end: SeqNum,
                visit: &mut dyn FnMut(SeqNum, &[u8]) -> std::ops::ControlFlow<()>,
            ) {
                self.reads.fetch_add(1, AOrdering::SeqCst);
                self.inner.for_each_in_range(origin, start, end, visit)
            }
            fn latest_seq(&self, origin: u64) -> Option<SeqNum> {
                self.inner.latest_seq(origin)
            }
        }

        let a = 0xAAAA;
        let inner = InMemoryChainReader::default();
        inner.append(a, SeqNum(1), b"v1".to_vec());
        let reader = Arc::new(Counting {
            inner,
            reads: AtomicU64::new(0),
        });
        let server = Arc::new(LocalMeshQueryExecutor::with_cache(
            reader.clone(),
            Arc::new(LruResultCache::default()),
            Arc::new(|| 0),
        ));
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, server.clone());
        let peer = FederatedMeshQueryExecutor::new(transport);
        let plan = || plan_between(a, 0, 10, vec![0xA]);
        let local = ExecuteOptions {
            bypass_cache: false,
            cache_policy: CachePolicy::Permanent,
        };

        // A local caller fills the server's cache.
        collect_rows(server.execute_with(plan(), local).await.unwrap().rows).await;
        // A peer loops zero-TTL requests for the same plan.
        let zero = ExecuteOptions {
            bypass_cache: false,
            cache_policy: CachePolicy::TimeBound {
                ttl: Duration::ZERO,
            },
        };
        for _ in 0..5 {
            let running = peer.execute_with(plan(), zero).await.unwrap();
            assert_eq!(collect_rows(running.rows).await.len(), 1);
        }
        // Local callers, Permanent and default, still hit.
        let before = reader.reads.load(AOrdering::SeqCst);
        collect_rows(server.execute_with(plan(), local).await.unwrap().rows).await;
        collect_rows(server.execute(plan()).await.unwrap().rows).await;
        assert_eq!(
            reader.reads.load(AOrdering::SeqCst),
            before,
            "a peer's zero-TTL requests evicted the server's cached entry"
        );
    }

    /// MDB-09: the loopback transport hands a request's options to the
    /// registered executor, for an atomic plan and for every leaf of a
    /// composite one.
    #[tokio::test]
    async fn loopback_transport_carries_the_callers_options() {
        use super::super::cache::CachePolicy;
        use super::super::executor::ExecuteOptions;
        use std::time::Duration;

        /// Records the options of every call, then answers with an
        /// empty stream.
        #[derive(Default)]
        struct RecordingExecutor {
            seen: Mutex<Vec<ExecuteOptions>>,
        }
        #[async_trait]
        impl MeshQueryExecutor for RecordingExecutor {
            async fn execute_with(
                &self,
                _plan: ExecutionPlan,
                options: ExecuteOptions,
            ) -> Result<RunningQuery, MeshError> {
                self.seen.lock().unwrap().push(options);
                Ok(RunningQuery {
                    handle: QueryHandle::new(0),
                    rows: Box::pin(futures::stream::empty()),
                })
            }
        }

        let remote = Arc::new(RecordingExecutor::default());
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, remote.clone());
        let fed = FederatedMeshQueryExecutor::new(transport);
        let options = ExecuteOptions {
            bypass_cache: true,
            cache_policy: CachePolicy::TimeBound {
                ttl: Duration::from_millis(1234),
            },
        };

        let running = fed
            .execute_with(plan_latest(0x1, vec![0xA]), options)
            .await
            .unwrap();
        collect_rows(running.rows).await;

        let count = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateCount {
                    input: Box::new(plan_between(0x1, 0, 10, vec![0xA]).root),
                    group_by: None,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let running = fed.execute_with(count, options).await.unwrap();
        collect_rows(running.rows).await;

        assert_eq!(*remote.seen.lock().unwrap(), vec![options, options]);
    }

    /// A federated `HashJoin` over two remote `BetweenRead` leaves,
    /// joining on payload field `k`.
    fn federated_field_join_plan(
        a: u64,
        b: u64,
        kind: super::super::query::JoinKind,
        strategy: super::super::planner::JoinStrategy,
    ) -> ExecutionPlan {
        use super::super::planner::JoinKeyMode;
        let leaf = |origin: u64, node: u64| {
            Box::new(OperatorNode {
                operator: OperatorPlan::BetweenRead {
                    origin,
                    start: SeqNum(1),
                    end: SeqNum(10),
                },
                target_nodes: vec![node],
                cost: CostEstimate::default(),
            })
        };
        ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: leaf(a, 0xA),
                    right: leaf(b, 0xB),
                    key_mode: JoinKeyMode::Field("k".to_string()),
                    kind,
                    strategy,
                    watermark: std::time::Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        }
    }

    // BUG_AUDIT_2026_11_14 MDB-04: a federated outer join keeps a
    // preserved-side row whose join field is missing, under both
    // strategies. The federated executor had its own copies of the
    // join loops, which dropped them: hash LeftOuter/RightOuter lost
    // the preserved build rows, hash FullOuter the right ones, and
    // sort-merge both.
    #[tokio::test]
    async fn federated_outer_joins_keep_preserved_missing_key_rows() {
        use super::super::planner::JoinStrategy;
        use super::super::query::{JoinKind, JoinedRowPayload};

        let a = 0xAAAA;
        let b = 0xBBBB;
        for strategy in [JoinStrategy::HashBroadcast, JoinStrategy::SortMerge] {
            for kind in [
                JoinKind::LeftOuter,
                JoinKind::RightOuter,
                JoinKind::FullOuter,
            ] {
                let node_a = local_executor_with(&[
                    (a, 1, br#"{"k":"v"}"#.as_slice()),
                    (a, 2, br#"{"other":1}"#.as_slice()),
                ]);
                let node_b = local_executor_with(&[
                    (b, 1, br#"{"k":"v"}"#.as_slice()),
                    (b, 2, br#"{"other":2}"#.as_slice()),
                ]);
                let transport = Arc::new(LoopbackTransport::new());
                transport.register(0xA, node_a);
                transport.register(0xB, node_b);
                let fed = FederatedMeshQueryExecutor::new(transport);

                let running = fed
                    .execute(federated_field_join_plan(a, b, kind, strategy))
                    .await
                    .unwrap();
                let decoded: Vec<JoinedRowPayload> = collect_rows(running.rows)
                    .await
                    .into_iter()
                    .map(|r| postcard::from_bytes(&r.unwrap().payload).unwrap())
                    .collect();

                let matched = decoded
                    .iter()
                    .filter(|j| j.left.is_some() && j.right.is_some())
                    .count();
                assert_eq!(matched, 1, "{strategy:?} {kind:?}: {decoded:?}");
                let left_no_key = decoded.iter().any(|j| {
                    j.right.is_none() && j.left.as_ref().map(|l| l.seq) == Some(SeqNum(2))
                });
                let right_no_key = decoded.iter().any(|j| {
                    j.left.is_none() && j.right.as_ref().map(|r| r.seq) == Some(SeqNum(2))
                });
                let keeps_left = matches!(kind, JoinKind::LeftOuter | JoinKind::FullOuter);
                let keeps_right = matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter);
                assert_eq!(
                    left_no_key, keeps_left,
                    "{strategy:?} {kind:?}: left missing-key row: {decoded:?}"
                );
                assert_eq!(
                    right_no_key, keeps_right,
                    "{strategy:?} {kind:?}: right missing-key row: {decoded:?}"
                );
                assert_eq!(
                    decoded.len(),
                    1 + usize::from(keeps_left) + usize::from(keeps_right),
                    "{strategy:?} {kind:?}: {decoded:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn federated_aggregate_count_no_group_by_returns_total() {
        use super::super::planner::CostEstimate;
        use super::super::query::{AggregateRowPayload, AggregateValue};

        let chain = 0xCAFE;
        let node = local_executor_with(&[
            (chain, 1, b"x"),
            (chain, 2, b"y"),
            (chain, 3, b"z"),
            (chain, 4, b"w"),
        ]);
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, node);

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateCount {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![0xA],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let running = fed.execute(plan).await.unwrap();
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        let decoded: AggregateRowPayload = postcard::from_bytes(&rows[0].payload).unwrap();
        assert_eq!(decoded.group, None);
        assert_eq!(decoded.value, AggregateValue::Count(4));
    }

    #[test]
    fn call_id_is_unique_across_federated_executors_on_same_host() {
        // Regression: per-executor counters previously
        // collided when two federated executors on the same
        // caller hit a shared remote. The process-global
        // counter makes every allocated id unique across all
        // federated executors in the process.
        let t1 = Arc::new(LoopbackTransport::new());
        let t2 = Arc::new(LoopbackTransport::new());
        let fed1 = FederatedMeshQueryExecutor::new(t1);
        let fed2 = FederatedMeshQueryExecutor::new(t2);
        let mut seen = std::collections::HashSet::<u64>::new();
        for _ in 0..32 {
            assert!(seen.insert(fed1.allocate_id()), "fed1 self-collision");
            assert!(seen.insert(fed2.allocate_id()), "fed2 self-collision");
        }
    }

    #[tokio::test]
    async fn cancel_after_composite_aggregate_short_circuits_materialized_stream() {
        // Regression: pre-fix, federated composite operators
        // (Aggregate / Join / Window / Filter) materialized
        // their output into `futures::stream::iter(out)` and
        // allocated a fresh `QueryHandle` per recursive call.
        // The outer `running.handle.cancel()` was a no-op for
        // every composite plan because the materialized iter
        // ignored the cancel flag. This test pins the fixed
        // behavior: cancel after composite materialization
        // surfaces `QueryCancelled` from the row stream.
        use super::super::planner::CostEstimate;

        let chain = 0xC0DE;
        let node = local_executor_with(&[(chain, 1, b"x"), (chain, 2, b"y"), (chain, 3, b"z")]);
        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, node);

        let fed = FederatedMeshQueryExecutor::new(transport);
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::AggregateCount {
                    input: Box::new(OperatorNode {
                        operator: OperatorPlan::BetweenRead {
                            origin: chain,
                            start: SeqNum(1),
                            end: SeqNum(10),
                        },
                        target_nodes: vec![0xA],
                        cost: CostEstimate::default(),
                    }),
                    group_by: None,
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };

        let running = fed.execute(plan).await.unwrap();
        running.handle.cancel();
        let rows = collect_rows(running.rows).await;
        assert!(
            rows.iter()
                .any(|r| matches!(r, Err(MeshError::QueryCancelled))),
            "expected QueryCancelled to surface from a cancelled composite stream, got {rows:?}"
        );
    }

    #[tokio::test]
    async fn three_nodes_disjoint_chains_route_independently() {
        // Each node holds a different chain. Two queries fan
        // out to different targets via the same transport.
        let chain_x = 0x111;
        let chain_y = 0x222;
        let node_a = local_executor_with(&[(chain_x, 1, b"x-1")]);
        let node_b = local_executor_with(&[(chain_y, 1, b"y-1")]);
        let node_c = local_executor_with(&[]);

        let transport = Arc::new(LoopbackTransport::new());
        transport.register(0xA, node_a);
        transport.register(0xB, node_b);
        transport.register(0xC, node_c);

        let fed = FederatedMeshQueryExecutor::new(transport);

        let rows_x: Vec<_> = collect_rows(
            fed.execute(plan_latest(chain_x, vec![0xA]))
                .await
                .unwrap()
                .rows,
        )
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
        assert_eq!(rows_x.len(), 1);
        assert_eq!(rows_x[0].payload, b"x-1");

        let rows_y: Vec<_> = collect_rows(
            fed.execute(plan_latest(chain_y, vec![0xB]))
                .await
                .unwrap()
                .rows,
        )
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
        assert_eq!(rows_y.len(), 1);
        assert_eq!(rows_y[0].payload, b"y-1");
    }

    /// A transport that, like `MeshDbWireTransport`, demultiplexes
    /// responses by `call_id` and refuses a `call_id` already in flight.
    /// A call stays in flight until its response stream is dropped.
    struct DemuxTransport {
        inner: Arc<LoopbackTransport>,
        inflight: Arc<Mutex<std::collections::HashSet<u64>>>,
    }

    struct Release {
        id: u64,
        inflight: Arc<Mutex<std::collections::HashSet<u64>>>,
    }
    impl Drop for Release {
        fn drop(&mut self) {
            self.inflight.lock().unwrap().remove(&self.id);
        }
    }

    #[async_trait]
    impl MeshDbTransport for DemuxTransport {
        async fn send(
            &self,
            node: u64,
            request: MeshDbRequest,
        ) -> Result<ResponseStream, TransportError> {
            let MeshDbRequest::Execute { call_id, .. } = &request else {
                return self.inner.send(node, request).await;
            };
            let id = *call_id;
            if !self.inflight.lock().unwrap().insert(id) {
                return Err(TransportError::Other(format!(
                    "call_id {id} is already in flight"
                )));
            }
            let release = Release {
                id,
                inflight: self.inflight.clone(),
            };
            let stream = self.inner.send(node, request).await?;
            Ok(Box::pin(stream.map(move |response| {
                let _held = &release;
                response
            })))
        }
    }

    /// Notes what each request asks for, and refuses aggregates if told to.
    struct Recording {
        inner: LoopbackTransport,
        aggregates: Mutex<Vec<bool>>,
        refuse: bool,
    }

    #[async_trait]
    impl MeshDbTransport for Recording {
        async fn send(
            &self,
            node: u64,
            request: MeshDbRequest,
        ) -> Result<ResponseStream, TransportError> {
            if let MeshDbRequest::Execute { call_id, plan, .. } = &request {
                let aggregate = aggregate_targets(&plan.root).is_some();
                self.aggregates.lock().unwrap().push(aggregate);
                if aggregate && self.refuse {
                    let error = MeshError::PlannerError {
                        detail: "reads only".into(),
                    };
                    let call_id = *call_id;
                    let answer = MeshDbResponse::Error { call_id, error };
                    return Ok(Box::pin(futures::stream::iter([answer])));
                }
            }
            self.inner.send(node, request).await
        }
    }

    /// An aggregate over a remote chain is computed by a node that holds it.
    /// One whose executor does not do that is asked for the rows.
    #[tokio::test]
    async fn an_aggregate_runs_where_the_data_is() {
        use super::super::query::{AggregateRowPayload, AggregateValue, NumericAggregateKind};
        let count = |input| OperatorPlan::AggregateCount {
            input,
            group_by: None,
        };
        let sum = |input| OperatorPlan::AggregateNumeric {
            input,
            group_by: None,
            field_path: "seq".into(),
            kind: NumericAggregateKind::Sum,
        };
        for refuse in [false, true] {
            for (operator, expected) in [
                (
                    &count as &dyn Fn(Box<OperatorNode>) -> OperatorPlan,
                    AggregateValue::Count(3),
                ),
                (&sum, AggregateValue::Sum(6.0)),
            ] {
                let inner = LoopbackTransport::new();
                inner.register(
                    0xB,
                    local_executor_with(&[(7, 1, b"a"), (7, 2, b"b"), (7, 3, b"c")]),
                );
                let transport = Arc::new(Recording {
                    inner,
                    aggregates: Mutex::default(),
                    refuse,
                });
                let fed = FederatedMeshQueryExecutor::new(transport.clone());
                // The first holder cannot be reached.
                let read = Box::new(plan_between(7, 1, 10, vec![0xA, 0xB]).root);
                let plan = ExecutionPlan {
                    root: OperatorNode {
                        operator: operator(read),
                        target_nodes: vec![],
                        cost: CostEstimate::default(),
                    },
                    total_cost: CostEstimate::default(),
                };
                let rows = collect_rows(fed.execute(plan).await.unwrap().rows).await;
                assert_eq!(rows.len(), 1);
                let payload = &rows[0].as_ref().unwrap().payload;
                let row: AggregateRowPayload = postcard::from_bytes(payload).unwrap();
                assert_eq!(row.value, expected);
                let asked: &[bool] = if refuse {
                    // Refused by the first, which is then asked for the rows.
                    &[true, false, false]
                } else {
                    &[true, true]
                };
                assert_eq!(*transport.aggregates.lock().unwrap(), asked);
            }
        }
    }

    /// Its left node has nothing more to send until the right one has been
    /// read to the end.
    struct LeftAfterRight(Arc<tokio::sync::Notify>);

    #[async_trait]
    impl MeshDbTransport for LeftAfterRight {
        async fn send(
            &self,
            node: u64,
            _request: MeshDbRequest,
        ) -> Result<ResponseStream, TransportError> {
            use super::super::protocol::ResultBatch;
            const ROWS: u64 = 500;
            let read = self.0.clone();
            let row = move |seq| ResultRow {
                origin: node,
                seq: SeqNum(seq),
                payload: vec![],
            };
            let batch = |batch| MeshDbResponse::Batch { call_id: 1, batch };
            if node == 0xA {
                let first = futures::stream::iter([batch(ResultBatch::chunk(vec![row(1)]))]);
                let rest = futures::stream::once(async move {
                    read.notified().await;
                    batch(ResultBatch::last(vec![row(2)]))
                });
                return Ok(Box::pin(first.chain(rest)));
            }
            Ok(Box::pin(futures::stream::iter(1..=ROWS).map(move |seq| {
                if seq < ROWS {
                    return batch(ResultBatch::chunk(vec![row(seq)]));
                }
                read.notify_one();
                batch(ResultBatch::last(vec![row(seq)]))
            })))
        }
    }

    /// A join reads both sides at once. A server gives a caller that reads
    /// nothing up, so a slow left side used to fail the right one.
    #[tokio::test]
    async fn a_join_reads_its_right_side_while_the_left_is_slow() {
        let read = |origin, node| OperatorNode {
            operator: OperatorPlan::BetweenRead {
                origin,
                start: SeqNum(1),
                end: SeqNum(1000),
            },
            target_nodes: vec![node],
            cost: CostEstimate::default(),
        };
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(read(1, 0xA)),
                    right: Box::new(read(2, 0xB)),
                    key_mode: super::super::planner::JoinKeyMode::Seq,
                    kind: super::super::query::JoinKind::Inner,
                    strategy: super::super::planner::JoinStrategy::HashBroadcast,
                    watermark: std::time::Duration::from_secs(5),
                },
                target_nodes: vec![],
                cost: CostEstimate::default(),
            },
            total_cost: CostEstimate::default(),
        };
        let fed = FederatedMeshQueryExecutor::new(Arc::new(LeftAfterRight(Arc::default())));
        let running = tokio::time::timeout(std::time::Duration::from_secs(10), fed.execute(plan))
            .await
            .expect("the right side is read")
            .expect("joins");
        assert_eq!(collect_rows(running.rows).await.len(), 2);
    }

    // BUG_AUDIT_2026_11_14 MDB-01: both inputs of a remote-on-remote join
    // are in flight at once, and each needs its own wire call id.
    #[tokio::test]
    async fn concurrent_join_inputs_use_distinct_wire_call_ids() {
        use super::super::planner::{CostEstimate, JoinKeyMode};
        use super::super::query::JoinKind;
        use std::time::Duration;

        let a = 0x111;
        let b = 0x222;
        let loopback = Arc::new(LoopbackTransport::new());
        loopback.register(0xA, local_executor_with(&[(a, 2, b"a-2")]));
        loopback.register(0xB, local_executor_with(&[(b, 2, b"b-2")]));
        let transport = Arc::new(DemuxTransport {
            inner: loopback,
            inflight: Arc::new(Mutex::new(std::collections::HashSet::new())),
        });
        let fed = FederatedMeshQueryExecutor::new(transport);
        let read = |origin: u64, node: u64| OperatorNode {
            operator: OperatorPlan::BetweenRead {
                origin,
                start: SeqNum(1),
                end: SeqNum(10),
            },
            target_nodes: vec![node],
            cost: CostEstimate::default(),
        };
        let plan = ExecutionPlan {
            root: OperatorNode {
                operator: OperatorPlan::HashJoin {
                    left: Box::new(read(a, 0xA)),
                    right: Box::new(read(b, 0xB)),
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
        let running = fed.execute(plan).await.expect("both join inputs dispatch");
        let rows: Vec<ResultRow> = collect_rows(running.rows)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
    }
}
