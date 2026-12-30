"""Type stubs for net native module."""

import os
from typing import Iterator, Optional

class IngestResult:
    """Result of an ingestion operation."""

    @property
    def shard_id(self) -> int:
        """Shard the event was assigned to."""
        ...

    @property
    def timestamp(self) -> int:
        """Insertion timestamp (nanoseconds)."""
        ...

class StoredEvent:
    """A stored event returned from polling."""

    @property
    def id(self) -> str:
        """Backend-specific event ID."""
        ...

    @property
    def raw(self) -> str:
        """Raw JSON payload as string."""
        ...

    @property
    def insertion_ts(self) -> int:
        """Insertion timestamp (nanoseconds)."""
        ...

    @property
    def shard_id(self) -> int:
        """Shard ID."""
        ...

    def parse(self) -> dict:
        """Parse the raw JSON into a Python dict."""
        ...

class PollResponse:
    """Poll response containing events and cursor."""

    @property
    def events(self) -> list[StoredEvent]:
        """List of events."""
        ...

    @property
    def next_id(self) -> Optional[str]:
        """Next ID for pagination (pass to next poll as cursor)."""
        ...

    @property
    def has_more(self) -> bool:
        """Whether there are more events available."""
        ...

    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[StoredEvent]: ...

class Stats:
    """Ingestion statistics."""

    @property
    def events_ingested(self) -> int:
        """Total events ingested."""
        ...

    @property
    def events_dropped(self) -> int:
        """Events refused due to backpressure; the producer was told."""
        ...

    @property
    def events_evicted(self) -> int:
        """Events accepted and then evicted to make room for newer ones.

        The loss under the default ``drop_oldest`` mode, where the
        producer always succeeds and ``events_dropped`` never
        increments.
        """
        ...

    @property
    def batches_dispatched(self) -> int:
        """Batches handed to the adapter: the counter of dispatch progress."""
        ...

class Net:
    """
    High-performance event bus for Python.

    Example:
        >>> from net import Net
        >>> bus = Net(num_shards=4)
        >>> bus.ingest_raw('{"token": "hello"}')
        IngestResult(shard_id=2, timestamp=1234567890)
        >>> bus.shutdown()

    Can also be used as a context manager:
        >>> with Net() as bus:
        ...     bus.ingest_raw('{"data": "value"}')
    """

    def __init__(
        self,
        num_shards: Optional[int] = None,
        ring_buffer_capacity: Optional[int] = None,
        backpressure_mode: Optional[str] = None,
        redis_url: Optional[str] = None,
        redis_prefix: Optional[str] = None,
        redis_pipeline_size: Optional[int] = None,
        redis_pool_size: Optional[int] = None,
        redis_connect_timeout_ms: Optional[int] = None,
        redis_command_timeout_ms: Optional[int] = None,
        redis_max_stream_len: Optional[int] = None,
        jetstream_url: Optional[str] = None,
        jetstream_prefix: Optional[str] = None,
        jetstream_connect_timeout_ms: Optional[int] = None,
        jetstream_request_timeout_ms: Optional[int] = None,
        jetstream_max_messages: Optional[int] = None,
        jetstream_max_bytes: Optional[int] = None,
        jetstream_max_age_ms: Optional[int] = None,
        jetstream_replicas: Optional[int] = None,
        net_bind_addr: Optional[str] = None,
        net_peer_addr: Optional[str] = None,
        net_psk: Optional[str] = None,
        net_role: Optional[str] = None,
        net_peer_public_key: Optional[str] = None,
        net_secret_key: Optional[str] = None,
        net_public_key: Optional[str] = None,
        net_reliability: Optional[str] = None,
        net_heartbeat_interval_ms: Optional[int] = None,
        net_session_timeout_ms: Optional[int] = None,
        net_batched_io: Optional[bool] = None,
        net_packet_pool_size: Optional[int] = None,
    ) -> None:
        """
        Create a new Net event bus.

        Args:
            num_shards: Number of shards (defaults to CPU core count)
            ring_buffer_capacity: Ring buffer capacity per shard (must be power of 2)
            backpressure_mode: One of "drop_newest", "drop_oldest", "fail_producer"
            redis_url: Redis connection URL (e.g., "redis://localhost:6379")
            redis_prefix: Stream key prefix (default: "net")
            redis_pipeline_size: Maximum commands per pipeline; a batch is one atomic pipeline, never split, so a batch max size above this is refused (default: 1,000,000, the largest batch size allowed)
            redis_pool_size: Number of Redis connections, at most 256; each shard keeps to one (default: 1)
            redis_connect_timeout_ms: Connection timeout in milliseconds (default: 5000)
            redis_command_timeout_ms: Command timeout in milliseconds (default: 1000)
            redis_max_stream_len: Maximum stream length, unlimited if not set
            jetstream_url: NATS JetStream URL (e.g., "nats://localhost:4222")
            jetstream_prefix: Stream name prefix (default: "net")
            jetstream_connect_timeout_ms: Connection timeout in milliseconds (default: 5000)
            jetstream_request_timeout_ms: Request timeout in milliseconds (default: 5000)
            jetstream_max_messages: Maximum messages per stream, unlimited if not set
            jetstream_max_bytes: Maximum bytes per stream, unlimited if not set
            jetstream_max_age_ms: Maximum age for messages in milliseconds, unlimited if not set
            jetstream_replicas: Number of stream replicas (default: 1)
            net_bind_addr: Net local bind address (e.g., "127.0.0.1:9000")
            net_peer_addr: Net remote peer address (e.g., "127.0.0.1:9001")
            net_psk: Hex-encoded 32-byte pre-shared key
            net_role: Connection role - "initiator" or "responder"
            net_peer_public_key: Hex-encoded peer's public key (required for initiator)
            net_secret_key: Hex-encoded secret key (required for responder)
            net_public_key: Hex-encoded public key (required for responder)
            net_reliability: Reliability mode - "none", "light", or "full" (default: "none")
            net_heartbeat_interval_ms: Heartbeat interval in milliseconds (default: 5000)
            net_session_timeout_ms: Session timeout in milliseconds (default: 30000)
            net_batched_io: Enable batched I/O for Linux (default: False)
            net_packet_pool_size: Packet pool size (default: 64)
        """
        ...

    def ingest_raw(self, json: str) -> IngestResult:
        """
        Ingest a raw JSON string (fastest path).

        This is the recommended method for high-throughput ingestion.
        The JSON string is stored directly without parsing.

        Args:
            json: JSON string to ingest

        Returns:
            IngestResult with shard_id and timestamp
        """
        ...

    def ingest(self, event: dict) -> IngestResult:
        """
        Ingest a Python dict (convenience method).

        The dict is serialized to JSON before ingestion.
        For maximum performance, use `ingest_raw` with pre-serialized JSON.

        Args:
            event: Dict to ingest (will be JSON serialized)

        Returns:
            IngestResult with shard_id and timestamp
        """
        ...

    def ingest_raw_batch(self, events: list[str]) -> int:
        """
        Ingest multiple raw JSON strings in a batch.

        Args:
            events: List of JSON strings to ingest

        Returns:
            Number of successfully ingested events
        """
        ...

    def poll(
        self,
        limit: int,
        cursor: Optional[str] = None,
        filter: Optional[str] = None,
        ordering: Optional[str] = None,
    ) -> PollResponse:
        """
        Poll events from the bus.

        Args:
            limit: Maximum number of events to return
            cursor: Optional cursor to resume from
            filter: Optional JSON filter expression
            ordering: Event ordering - "none" (default, fastest) or "insertion_ts" (cross-shard ordering by timestamp)

        Returns:
            PollResponse with events and pagination cursor
        """
        ...

    def arrival_mark(self) -> str:
        """
        Where the bus's arrivals stand now, as an opaque token: take it
        before a ``poll`` that may come back empty, then pass it to
        ``wait_for_arrivals``.
        """
        ...

    def wait_for_arrivals(self, mark: str, timeout: float) -> bool:
        """
        Wait up to ``timeout`` seconds for events to arrive since ``mark``
        (from ``arrival_mark``). Returns ``True`` as soon as the bus
        dispatches a batch or its adapter receives events, and ``False``
        when the timeout passes first. The GIL is released while it waits.

        An adapter that cannot see other writers (Redis, JetStream) only
        ends the wait for batches this bus dispatched, so keep the timeout
        to the poll interval you would have slept.
        """
        ...

    async def wait_for_arrivals_async(self, mark: str, timeout: float) -> bool:
        """
        ``wait_for_arrivals`` as an awaitable: it holds no thread while it
        waits, so any number of asyncio subscribers can be idle at once.
        Cancelling the awaiting task ends the wait.
        """
        ...

    def num_shards(self) -> int:
        """Get the number of active shards."""
        ...

    def stats(self) -> Stats:
        """Get ingestion statistics."""
        ...

    def shutdown(self) -> None:
        """Gracefully shutdown the event bus."""
        ...

    def __enter__(self) -> "Net": ...
    def __exit__(self, exc_type, exc_val, exc_tb) -> bool: ...

# =========================================================================
# CortEX adapter (requires the `cortex` feature at build time)
# =========================================================================

from typing import Any, Awaitable, Callable, Dict, Iterator, List, Literal, Optional, Sequence, Tuple, Union

class Redex:
    """Local RedEX manager. One handle per node; shared by all adapters.

    persistent_dir: when provided, adapters opened with persistent=True
    write their channel's idx/dat files under this directory and
    replay them on reopen.
    """
    def __init__(self, persistent_dir: Optional[str] = None) -> None: ...
    def sweep_retention(self) -> None:
        """Apply retention to every file this manager has open. Every
        file is swept even when one fails; the first failure raises
        `RedexError`."""
        ...
    def open_file(
        self,
        name: str,
        *,
        persistent: bool = False,
        fsync_every_n: Optional[int] = None,
        fsync_interval_ms: Optional[int] = None,
        retention_max_events: Optional[int] = None,
        retention_max_bytes: Optional[int] = None,
        retention_max_age_ms: Optional[int] = None,
        retention_slack: bool = False,
        replication: bool = False,
        replication_factor: Optional[int] = None,
        replication_heartbeat_ms: Optional[int] = None,
        replication_placement: Optional[str] = None,
        replication_pinned_nodes: Optional[List[int]] = None,
        replication_leader_pinned: Optional[int] = None,
        replication_on_under_capacity: Optional[str] = None,
        replication_budget_fraction: Optional[float] = None,
        replication_placement_metadata: Optional[Dict[str, str]] = None,
        replication_quiet_when_idle: Optional[bool] = None,
        replication_peer_sync_bytes_per_s: Optional[int] = None,
        replication_on_behind_retention: Optional[str] = None,
    ) -> "RedexFile":
        """Open (or get) a raw RedEX file for domain-agnostic persistent
        logging. Bypasses the CortEX fold layer — use when you want an
        append-only log and will handle your own event model.

        `fsync_every_n` and `fsync_interval_ms` are mutually exclusive.
        With neither set, close / explicit sync are the only disk
        barriers (`FsyncPolicy::Never`).

        `retention_slack=True` lets a persistent file grow an eighth past
        its count or byte cap before a sweep trims it to the cap, so that a
        full log is not rewritten at every sweep. Age stays exact.

        `persistent=True` requires this Redex to have been constructed
        with a `persistent_dir`; otherwise raises `RedexError`.

        `replication=True` replicates the channel across nodes; call
        `enable_replication` first. With `replication_placement="pinned"`
        each node in `replication_pinned_nodes` joins as a replica and the
        set elects a leader (`replication_leader_pinned` if healthy).
        With `"standard"` (the default) or `"colocation_strict"`, every
        node that opens the channel is a candidate and each picks the
        same `replication_factor` replicas. `replication_placement_metadata`
        carries the hints: `colocate-with` (prefer candidates holding that
        chain) and `colocate-with-strict` (require it; mandatory for
        `"colocation_strict"`), each a chain's 16 lowercase hex digit
        origin hash, and `intent` (an intent from the default registry).

        `replication_quiet_when_idle=True` heartbeats every 20 intervals
        instead of every one while every replica holds the leader's log
        and nothing changes. A replica that fails meanwhile is noticed
        after 20 times the usual silence, so it is for channels written
        once or rarely. Blob chunk channels always have it on.

        `replication_peer_sync_bytes_per_s` is the most catch-up data this
        node sends one peer, in bytes per second, for all its channels with
        the same value together: at least 262144, by default 125000000
        (1 Gbit/s).

        `replication_on_behind_retention` says what a persistent replica that
        holds events does when its leader has trimmed the next ones. `"hold"`
        (the default) keeps its log and gets no further events; `"reset"`
        starts again at the first event the leader still has, and sets the
        old ones aside in the channel's directory.
        """
        ...
    def enable_replication(self, mesh: "NetMesh") -> None:
        """Install cross-node replication rooted at `mesh`. Idempotent."""
        ...
    def disable_replication(self) -> None:
        """Undo `enable_replication`: shut every channel's replication
        down and release the mesh. Idempotent; open files stay open."""
        ...
    def replication_runtime_count(self) -> int: ...
    def replication_prometheus_text(self) -> str: ...
    def enable_greedy_dataforts(
        self,
        mesh: "NetMesh",
        *,
        scopes: Optional[List[str]] = None,
        proximity_max_rtt_ms: Optional[int] = None,
        per_channel_cap_bytes: Optional[int] = None,
        total_cap_bytes: Optional[int] = None,
        bandwidth_budget_fraction: Optional[float] = None,
        nic_peak_bytes_per_s: Optional[int] = None,
        observer_inflight_cap: Optional[int] = None,
        intent_match: Optional[str] = None,
        colocation_policy: Optional[str] = None,
    ) -> None: ...
    def disable_greedy_dataforts(self) -> None: ...
    def greedy_cached_channel_count(self) -> int: ...
    def greedy_cache_for(self, channel: str) -> RedexFile | None: ...
    def greedy_prometheus_text(self) -> str: ...
    def enable_gravity_for_greedy(
        self,
        mesh: "NetMesh",
        *,
        tick_interval_ms: int = 500,
        enabled: bool = True,
        emit_threshold_ratio: Optional[float] = None,
        decay_half_life_secs: Optional[int] = None,
        normalization_reference_rate: Optional[float] = None,
    ) -> None: ...
    def disable_gravity_for_greedy(self) -> None: ...

class RedexEvent:
    """A materialized RedEX event: `seq` + `payload` + checksum /
    inline flag. Yielded by `RedexFile.read_range` / `RedexTailIter`."""

    seq: int
    payload: bytes
    checksum: int
    is_inline: bool

class RedexFile:
    """Raw RedEX file handle.

    Append / tail / read without the CortEX adapter layer. Safe to
    share; all methods take `&self`. Dropping the last reference does
    NOT close the file — call `close()` explicitly.
    """
    def append(self, payload: bytes) -> int:
        """Append one payload; returns the assigned sequence number."""
        ...
    def append_batch(self, payloads: list[bytes]) -> int | None:
        """Append a batch atomically; returns the seq of the FIRST event,
        or `None` if `payloads` was empty (no events appended).
        Subsequent events are `first + 0, first + 1, ...`.
        """
        ...
    def read_range(self, start: int, end: int) -> list[RedexEvent]:
        """Read the half-open range `[start, end)` from the in-memory
        index. Only retained entries are returned — evicted seqs are
        silently skipped."""
        ...
    def __len__(self) -> int: ...
    def tail(self, from_seq: int = 0) -> "RedexTailIter":
        """Live tail iterator. Backfills `seq >= from_seq` atomically
        and then streams subsequent appends. Stop early with
        `iter.close()`; `StopIteration` fires when the file closes."""
        ...
    def sync(self) -> None:
        """Explicit fsync. Always fsyncs regardless of policy; no-op
        on heap-only files."""
        ...
    def sweep_retention(self) -> None:
        """Apply this file's retention caps now, compacting a persistent
        file in the same step. Retention does not run on append: a
        configured cap is not enforced until a sweep runs, on a
        replicated channel as much as any other. Raises `RedexError` if
        a persistent file's on-disk compaction fails; nothing is evicted
        then, so the cap is still unapplied."""
        ...
    def close(self) -> None:
        """Close the file. Outstanding tail iterators stop on their
        next `__next__` call."""
        ...

class RedexTailIter(Iterator[RedexEvent]):
    def __iter__(self) -> "RedexTailIter": ...
    def __next__(self) -> RedexEvent: ...
    def close(self) -> None: ...

class Task:
    """A materialized task record."""

    id: int
    title: str
    status: str  # "pending" | "completed"
    created_ns: int
    updated_ns: int

class TasksAdapter:
    @staticmethod
    def open(
        redex: Redex, origin_hash: int, persistent: bool = False
    ) -> "TasksAdapter": ...
    @staticmethod
    def open_from_snapshot(
        redex: Redex,
        origin_hash: int,
        state_bytes: bytes,
        last_seq: Optional[int] = None,
        persistent: bool = False,
    ) -> "TasksAdapter": ...
    def snapshot(self) -> tuple[bytes, Optional[int]]: ...
    def create(self, id: int, title: str, now_ns: int) -> int: ...
    def rename(self, id: int, new_title: str, now_ns: int) -> int: ...
    def complete(self, id: int, now_ns: int) -> int: ...
    def delete(self, id: int) -> int: ...
    def wait_for_seq(self, seq: int) -> None: ...
    def channel_hash(self) -> int: ...
    def token(self, seq: int) -> WriteToken: ...
    def wait_for_token(self, token: WriteToken, deadline_ms: int = 1000) -> None: ...
    def close(self) -> None: ...
    def is_running(self) -> bool: ...
    def count(self) -> int: ...
    def list_tasks(
        self,
        *,
        status: Optional[str] = None,
        title_contains: Optional[str] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Task]: ...
    def watch_tasks(
        self,
        *,
        status: Optional[str] = None,
        title_contains: Optional[str] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> "TaskWatchIter": ...
    def snapshot_and_watch_tasks(
        self,
        *,
        status: Optional[str] = None,
        title_contains: Optional[str] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> tuple[List[Task], "TaskWatchIter"]:
        """
        Atomic "paint + react" primitive. Returns `(snapshot, iter)` in
        one call; the iterator drops only leading emissions equal to
        `snapshot`, so a mutation racing construction is forwarded
        through instead of being silently dropped.

        Prefer this to calling `list_tasks` + `watch_tasks` separately
        — those race each other and a mutation landing between them
        would be lost.
        """
        ...

class TaskWatchIter(Iterator[List[Task]]):
    def __iter__(self) -> "TaskWatchIter": ...
    def __next__(self) -> List[Task]: ...
    def close(self) -> None: ...

class Memory:
    """A materialized memory record."""

    id: int
    content: str
    tags: List[str]
    source: str
    created_ns: int
    updated_ns: int
    pinned: bool

class MemoriesAdapter:
    @staticmethod
    def open(
        redex: Redex, origin_hash: int, persistent: bool = False
    ) -> "MemoriesAdapter": ...
    @staticmethod
    def open_from_snapshot(
        redex: Redex,
        origin_hash: int,
        state_bytes: bytes,
        last_seq: Optional[int] = None,
        persistent: bool = False,
    ) -> "MemoriesAdapter": ...
    def snapshot(self) -> tuple[bytes, Optional[int]]: ...
    def store(
        self,
        id: int,
        content: str,
        tags: List[str],
        source: str,
        now_ns: int,
    ) -> int: ...
    def retag(self, id: int, tags: List[str], now_ns: int) -> int: ...
    def pin(self, id: int, now_ns: int) -> int: ...
    def unpin(self, id: int, now_ns: int) -> int: ...
    def delete(self, id: int) -> int: ...
    def wait_for_seq(self, seq: int) -> None: ...
    def channel_hash(self) -> int: ...
    def token(self, seq: int) -> WriteToken: ...
    def wait_for_token(self, token: WriteToken, deadline_ms: int = 1000) -> None: ...
    def close(self) -> None: ...
    def is_running(self) -> bool: ...
    def count(self) -> int: ...
    def list_memories(
        self,
        *,
        source: Optional[str] = None,
        content_contains: Optional[str] = None,
        tag: Optional[str] = None,
        any_tag: Optional[List[str]] = None,
        all_tags: Optional[List[str]] = None,
        pinned: Optional[bool] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Memory]: ...
    def watch_memories(
        self,
        *,
        source: Optional[str] = None,
        content_contains: Optional[str] = None,
        tag: Optional[str] = None,
        any_tag: Optional[List[str]] = None,
        all_tags: Optional[List[str]] = None,
        pinned: Optional[bool] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> "MemoryWatchIter": ...
    def snapshot_and_watch_memories(
        self,
        *,
        source: Optional[str] = None,
        content_contains: Optional[str] = None,
        tag: Optional[str] = None,
        any_tag: Optional[List[str]] = None,
        all_tags: Optional[List[str]] = None,
        pinned: Optional[bool] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> tuple[List[Memory], "MemoryWatchIter"]:
        """Atomic snapshot + watch. See `TasksAdapter.snapshot_and_watch_tasks`."""
        ...

class MemoryWatchIter(Iterator[List[Memory]]):
    def __iter__(self) -> "MemoryWatchIter": ...
    def __next__(self) -> List[Memory]: ...
    def close(self) -> None: ...

class ViewWatchIter:
    def __iter__(self) -> "ViewWatchIter": ...
    def __next__(self) -> Optional[Dict[str, Any]]: ...
    def close(self) -> None: ...

class ViewAdapter:
    @staticmethod
    def open(
        redex: Redex,
        channel: str,
        origin_hash: int,
        config: Union[Dict[str, Any], str],
        persistent: bool = False,
    ) -> "ViewAdapter": ...
    @staticmethod
    def open_from_snapshot(
        redex: Redex,
        channel: str,
        origin_hash: int,
        config: Union[Dict[str, Any], str],
        state_bytes: bytes,
        last_seq: Optional[int] = None,
        persistent: bool = False,
    ) -> "ViewAdapter": ...
    def ingest(self, event: Any) -> int: ...
    def ingest_json(self, payload: str) -> int: ...
    def get(
        self, key: Union[str, Sequence[str], None] = None
    ) -> Optional[Dict[str, Any]]: ...
    def list(
        self,
        *,
        prefix: Union[str, Sequence[str], None] = None,
        after: Union[str, Sequence[str], None] = None,
        limit: Optional[int] = None,
    ) -> List[Tuple[List[str], Dict[str, Any]]]: ...
    def count(self) -> int: ...
    def stats(self) -> Dict[str, Optional[int]]: ...
    def config_json(self) -> str: ...
    def watch(
        self, key: Union[str, Sequence[str], None] = None
    ) -> ViewWatchIter: ...
    def snapshot(self) -> tuple[bytes, Optional[int]]: ...
    def wait_for_seq(self, seq: int) -> None: ...
    def channel_hash(self) -> int: ...
    def token(self, seq: int) -> WriteToken: ...
    def wait_for_token(self, token: WriteToken, deadline_ms: int = 1000) -> None: ...
    def close(self) -> None: ...
    def is_running(self) -> bool: ...

class NetDb:
    """Unified NetDB handle bundling TasksAdapter + MemoriesAdapter.

    Access per-model adapters via the `.tasks` / `.memories`
    properties. For raw event / stream access, drop down to the
    underlying adapters.
    """

    @staticmethod
    def open(
        *,
        origin_hash: int,
        persistent_dir: Optional[str] = None,
        persistent: bool = False,
        with_tasks: bool = False,
        with_memories: bool = False,
    ) -> "NetDb": ...
    @staticmethod
    def open_from_snapshot(
        bundle: bytes,
        *,
        origin_hash: int,
        persistent_dir: Optional[str] = None,
        persistent: bool = False,
        with_tasks: bool = False,
        with_memories: bool = False,
    ) -> "NetDb": ...
    @property
    def tasks(self) -> Optional[TasksAdapter]: ...
    @property
    def memories(self) -> Optional[MemoriesAdapter]: ...
    def snapshot(self) -> bytes: ...
    def close(self) -> None: ...

class WorkflowTaskState:
    """Materialized lifecycle state of one workflow task."""

    step: int
    status: str  # "submitted" | "running" | "waiting" | "blocked" | "done" | "failed"
    attempts: int

class WorkflowStatusCounts:
    """Roll-up of workflow task counts per status."""

    submitted: int
    running: int
    waiting: int
    blocked: int
    done: int
    failed: int

class WorkflowAdapter:
    """Typed task-lifecycle adapter — a single-writer RedEX chain folded
    into per-task `{ step, status, attempts }`.

    Every mutator appends one event and returns its sequence number; hand
    that seq to `wait_for_seq` to block until the fold has caught up. A
    terminal task (`done` / `failed`) is never moved again.
    """

    @staticmethod
    def open(
        redex: Redex, origin_hash: int, persistent: bool = False
    ) -> "WorkflowAdapter": ...
    @staticmethod
    def open_from_snapshot(
        redex: Redex,
        origin_hash: int,
        state_bytes: bytes,
        last_seq: Optional[int] = None,
        persistent: bool = False,
    ) -> "WorkflowAdapter":
        """Open from a `snapshot()` pair, skipping replay through `last_seq`."""
        ...
    def submit(self, id: int) -> int:
        """Submit a new task — enters at step 0, `submitted`."""
        ...
    def transition(self, id: int, status: str) -> int:
        """Set a task's status. Raises `CortexError` on an unknown status."""
        ...
    def start(self, id: int) -> int:
        """Mark the task `running`."""
        ...
    def wait(self, id: int) -> int:
        """Park the task `waiting`."""
        ...
    def block(self, id: int) -> int:
        """Park the task `blocked`."""
        ...
    def complete(self, id: int) -> int:
        """Mark the task `done` (terminal success)."""
        ...
    def fail(self, id: int) -> int:
        """Mark the task `failed` (terminal failure)."""
        ...
    def advance(self, id: int) -> int:
        """Advance the step cursor: bumps `step`, resets `attempts`."""
        ...
    def retry(self, id: int) -> int:
        """Retry the current step. Never resurrects a `done` task."""
        ...
    def delete(self, id: int) -> int:
        """Delete a task, reclaiming its whole linked subtree."""
        ...
    def link(self, parent: int, child: int) -> int:
        """Record a parent->child lineage edge (idempotent)."""
        ...
    def request_cancel(self, id: int) -> int:
        """Request cancellation — a worker-observed signal, not a kill."""
        ...
    def get(self, id: int) -> Optional[WorkflowTaskState]:
        """Current state for `id`, or `None` if the task is unknown."""
        ...
    def is_cancel_requested(self, id: int) -> bool: ...
    def subtree(self, id: int) -> List[int]:
        """`id` plus all transitive descendants — the `delete` subtree."""
        ...
    def status_counts(self) -> WorkflowStatusCounts: ...
    def snapshot(self) -> Tuple[bytes, Optional[int]]:
        """Capture a state snapshot as `(state_bytes, last_seq)` — the pair
        `open_from_snapshot` takes back."""
        ...
    def fan_out(self, group: "ShardGroup") -> int:
        """Submit every shard task in `group`; returns the last append seq."""
        ...
    def try_join(self, group: "ShardGroup") -> "JoinResult":
        """Submit the reduce once every shard is done, surface failed shards,
        or report pending. Idempotent — safe to poll."""
        ...
    def wait_for_seq(self, seq: int) -> None:
        """Block until every event up through `seq` has folded. Releases the
        GIL for the wait; raises `CortexError` if the fold task stopped."""
        ...

class ShardGroup:
    """A map-reduce shard group: the shard task ids plus the reduce task id.

    Hand it to `WorkflowAdapter.fan_out` to submit every shard, then poll
    `WorkflowAdapter.try_join` until the reduce is submitted.
    """

    def __init__(self, shards: List[int], reduce: int) -> None: ...

class JoinResult:
    """Outcome of a `WorkflowAdapter.try_join`.

    `kind` is `submitted` (the reduce was appended at `seq`),
    `already_submitted`, `pending` (shards still in flight), or `failed`.
    `seq` is populated only for `submitted`, `failed` only for `failed`.
    """

    kind: str  # "submitted" | "already_submitted" | "pending" | "failed"
    seq: Optional[int]
    failed: Optional[List[int]]

class TriggerAction:
    """A fired trigger's action: `kind` is `submit` or `start`, `id` the task
    the caller should act on. The engine itself starts nothing."""

    kind: str  # "submit" | "start"
    id: int

class TriggerEngine:
    """The pure trigger engine, bound to a `WorkflowAdapter` whose state it
    reads itself.

    Arm a dependency, then drive the engine with `on_task_change` /
    `on_tick`; each returns the `TriggerAction`s that fired for the caller
    to apply. `action_kind` is `submit` or `start` — anything else raises
    `CortexError`.
    """

    def __init__(self, wf: WorkflowAdapter) -> None: ...
    def arm_after_task(self, task: int, action_kind: str, action_id: int) -> None:
        """Fire the action once `task` is done."""
        ...
    def arm_if_result(
        self, task: int, key: str, value: str, action_kind: str, action_id: int
    ) -> None:
        """Fire the action once `task` is done AND its recorded result `key`
        equals `value` — record it first via `record_result`."""
        ...
    def record_result(self, task: int, key: str, value: str) -> None:
        """Record `task`'s result `key = value` for `arm_if_result`."""
        ...
    def arm_after_terminal(self, task: int, action_kind: str, action_id: int) -> None:
        """Fire the action once `task` reaches done OR failed."""
        ...
    def on_task_change(self, task: int, tick: int = 0) -> List[TriggerAction]:
        """`task` changed: evaluate the triggers waiting on it against the
        bound adapter's current state; returns the actions that fired."""
        ...
    def arm_at_tick(self, tick: int, action_kind: str, action_id: int) -> None:
        """Fire the action once the clock reaches `tick`."""
        ...
    def on_tick(self, now: int) -> List[TriggerAction]:
        """The clock advanced to `now`: fire and disarm every `AtTick`
        trigger whose deadline has passed."""
        ...
    def armed_count(self) -> int:
        """Total armed (not-yet-fired) triggers."""
        ...

class CortexError(Exception):
    """Raised by CortEX adapter operations (tasks, memories) on
    adapter-level failures: `adapter closed`, `fold stopped at seq N`,
    and underlying RedEX storage errors."""

class NetDbError(Exception):
    """Raised by NetDB handle-level operations: snapshot encode /
    decode, missing-model accesses. Per-adapter failures inside a
    NetDB still surface as `CortexError`."""

class RedexError(Exception):
    """Raised by raw RedEX file operations: append / tail / read /
    sync / close, invalid channel names, mutually-exclusive config
    options, or `persistent=True` without a `persistent_dir`."""

# =========================================================================
# Mesh transport + per-peer streams (`net` feature)
# =========================================================================

class NetKeypair:
    """Hex-encoded ed25519 keypair for encrypted UDP transport.

    Treat `secret_key` as secret material — persist via your own
    envelope encryption / secret manager.
    """

    public_key: str
    secret_key: str

def generate_net_keypair() -> NetKeypair:
    """Generate a fresh ed25519 keypair for encrypted UDP transport."""
    ...

class StreamData:
    """One event from a :class:`StreamInbox`, with its authenticated sender."""

    @property
    def peer_node_id(self) -> int: ...
    @property
    def stream_id(self) -> int: ...
    @property
    def payload(self) -> bytes: ...

class StreamInbox:
    """Every event on one stream, each with the peer that sent it.

    Returned by :meth:`NetMesh.open_stream_inbox`. At most ``capacity``
    events wait; beyond that they are dropped and counted in ``dropped``.
    """

    @property
    def stream_id(self) -> int: ...
    @property
    def dropped(self) -> int: ...
    def recv(self, timeout_ms: Optional[int] = None) -> Optional[StreamData]: ...
    def try_recv(self) -> Optional[StreamData]: ...
    def close(self) -> bool: ...
    def __enter__(self) -> "StreamInbox": ...
    def __exit__(self, *args: object) -> bool: ...

class StreamTerminal:
    """The end of a stream with one peer."""

    @property
    def peer_node_id(self) -> int: ...
    @property
    def stream_id(self) -> int: ...
    @property
    def cause(self) -> str:
        """``"send_failed"``, ``"receive_abandoned"``, or ``"ended"`` for a
        cause that this version does not know."""
        ...

class StreamTerminals:
    """Tells when a stream ends for good on this node.

    Returned by :meth:`NetMesh.open_stream_terminals`.
    """

    @property
    def stream_id(self) -> int: ...
    def recv(self, timeout_ms: Optional[int] = None) -> Optional[StreamTerminal]: ...
    def close(self) -> bool: ...
    def __enter__(self) -> "StreamTerminals": ...
    def __exit__(self, *args: object) -> bool: ...

class ClaimLostError(RuntimeError):
    """An exclusive claim was lost: work on the island has to stop now. Another
    node may get it 10 seconds later."""

    island: int
    reason: str
    """``"no_majority"``, ``"refused"``, ``"shutdown"`` or ``"released"``."""

class TooFewVotersError(RuntimeError):
    """Too few of an island's voters answered to say whether it is taken. A
    voter that has just started answers nobody for 30 seconds."""

class ExclusiveIsland:
    """An island that this node holds and no other node does. It renews itself.

    Returned by :meth:`NetMesh.claim_island_exclusive`. Use it as a context
    manager, or call :meth:`release` when the work is done. Ask :meth:`check`
    between the steps of the work, or have a thread in :meth:`wait_lost`.
    """

    @property
    def island(self) -> int: ...
    @property
    def fencing_token(self) -> int:
        """A number that is higher for every later holder of the island."""
        ...
    def check(self) -> None:
        """Raise :class:`ClaimLostError` unless the island is held right now."""
        ...
    def wait_lost(self, timeout: Optional[float] = None) -> bool:
        """Wait until the claim is lost or released, for ``timeout`` seconds at
        most. ``True`` if it was, ``False`` if the island is still held."""
        ...
    def release(self) -> None:
        """Give the island back. Raises :class:`ClaimLostError` if the claim had
        been lost before, or released."""
        ...
    def __enter__(self) -> "ExclusiveIsland": ...
    def __exit__(self, *args: object) -> bool: ...

class NetStream:
    """Opaque handle to an open mesh stream between this node and a peer."""

    @property
    def peer_node_id(self) -> int: ...
    @property
    def stream_id(self) -> int: ...

class NetStreamStats:
    """Snapshot of per-stream stats.

    `backpressure_events` is the cumulative count of rejections since
    the stream opened; `tx_credit_remaining` dipping to 0 means the
    next send will raise `BackpressureError`.
    """

    tx_seq: int
    rx_seq: int
    inbound_pending: int
    last_activity_ns: int
    active: bool
    backpressure_events: int
    tx_credit_remaining: int
    tx_window: int
    credit_grants_received: int
    credit_grants_sent: int

class NetMesh:
    """Multi-peer encrypted mesh handle.

    Manages connections to multiple peers over one UDP socket with
    automatic failure detection and rerouting. Open per-peer streams
    via `open_stream(...)`; send with `send_on_stream`, react to
    `BackpressureError` / `NotConnectedError` at the app layer.

    Canonical three send policies:

    * Drop on pressure — catch `BackpressureError`, record the drop.
    * Retry with backoff — `send_with_retry(stream, payloads, retries=8)`.
    * Block until clear — `send_blocking(stream, payloads)`.
    """

    def __init__(
        self,
        bind_addr: str,
        psk: str,
        heartbeat_interval_ms: Optional[int] = None,
        session_timeout_ms: Optional[int] = None,
        num_shards: Optional[int] = None,
        identity_seed: Optional[bytes] = None,
        capability_gc_interval_ms: Optional[int] = None,
        require_signed_capabilities: Optional[bool] = None,
        subnet: Optional[List[int]] = None,
        subnet_policy: Optional[dict] = None,
        reflex_override: Optional[str] = None,
        try_port_mapping: Optional[bool] = None,
        auto_direct_upgrade: Optional[bool] = None,
        permissive_channels: Optional[bool] = None,
        subnet_authorities: Optional[list] = None,
        subnet_attachment: Optional[list] = None,
        subnet_control_channel: Optional[str] = None,
        subnet_exports: Optional[list] = None,
        noise_static_key: Optional[bytes] = None,
        enable_sensing: Optional[bool] = None,
        sensing_incarnation_path: Optional[str] = None,
        capability_parts: Optional[bool] = None,
        peer_store: Optional[str] = None,
        inbound_queue_bytes: Optional[int] = None,
        island_voters: Optional[List[int]] = None,
        protected_call_limits: Optional[Dict[str, int]] = None,
        admission_replay: Optional[Dict[str, int]] = None,
    ) -> None:
        """Construct a new mesh node.

        ``subnet`` is 1–4 ints each in ``[0, 255]``. Defaults to
        ``SubnetId::GLOBAL`` (no restriction). ``subnet_policy`` is
        a dict of shape ``{"rules": [{"tag_prefix": str, "level":
        int, "values": {str: int}}]}`` that derives a subnet from
        the node's capability tags — see
        ``docs/SDK_SECURITY_SURFACE_PLAN.md``.

        - ``inbound_queue_bytes``: the most event bytes held for the receive
          calls. Past it, a reliable event waits with its sender, which sends
          it again, and a fire-and-forget one is dropped. Default 64 MiB; must
          be greater than 0.
        - ``island_voters``: the ids of the nodes that vote on
          ``claim_island_exclusive``, the same on every node of the mesh. Unset,
          the host of an island decides alone.
        - ``protected_call_limits``: how many protected (org-admitted) calls
          may be active at once: ``max_active_node`` (4096),
          ``max_active_per_caller`` (256), ``max_active_per_org`` (512).
        - ``admission_replay``: the size of the replay guard those calls pass
          through: ``max_entries``, ``max_entries_per_caller``,
          ``owner_reserved_entries``, ``max_entries_per_external_org``,
          ``fair_share_from_percent``. It remembers each call for about 330 s,
          so a cap of N admits about N / 330 calls a second, sustained.
        """
        ...

    @property
    def public_key(self) -> str:
        """Hex-encoded 32-byte Noise static public key."""
        ...
    @property
    def entity_id(self) -> bytes:
        """32-byte ed25519 entity id. Matches ``Identity.from_seed(seed).entity_id``
        when the mesh was constructed with ``identity_seed=seed``."""
        ...
    @property
    def node_id(self) -> int:
        """u64 node identifier derived from the keypair."""
        ...
    @property
    def local_addr(self) -> str:
        """This node's bound local UDP address (e.g. ``"127.0.0.1:54321"``);
        resolves the OS-assigned port for a ``:0`` bind."""
        ...

    def connect(
        self,
        peer_addr: str,
        peer_public_key: str,
        peer_node_id: int,
    ) -> None:
        """Connect to a peer (initiator). Blocks until handshake
        completes or the timeout elapses."""
        ...
    def accept(self, peer_node_id: int) -> str:
        """Accept an incoming connection (responder). Returns the
        peer's wire address."""
        ...
    def start(self) -> None:
        """Start the receive loop, heartbeats, and router.

        Idempotent: starting a running node returns normally. Raises
        ``RuntimeError`` when nothing was started because an ``accept()``
        is still mid-handshake; the node stays stopped (it would send but
        never receive), so retry once that ``accept()`` returns."""
        ...

    def rendezvous_string(self) -> str:
        """The invite ``rendezvous`` locator for this node (address + Noise
        static key + node id), to pass to ``OperatorEnrollment.invite``.
        (Requires the ``delegation`` feature.)"""
        ...
    def join(
        self, device: Identity, invite: str, name: str, tags: List[str]
    ) -> DelegationChain:
        """Device-side enrollment: enroll ``device``'s key into the mesh named
        by the ``invite`` string, returning the verified ``root -> device``
        chain. This node must be ``start()``ed. (Requires ``delegation``.)"""
        ...
    def serve_enrollment_auto(
        self,
        operator: "OperatorEnrollment",
        grant_ttl_seconds: int,
        max_depth: Optional[int] = ...,
    ) -> "EnrollmentServeHandle":
        """Operator-side: serve the full device lifecycle on this node (auto —
        the invite is the authorization): enroll (join) + renew. Hold the
        returned handle to keep the services open. This node must be
        ``start()``ed. (Requires ``delegation``.)"""
        ...
    def serve_enrollment(
        self,
        operator: "OperatorEnrollment",
        approver: Callable[["JoinRequest"], Union[bool, Awaitable[bool]]],
        grant_ttl_seconds: int,
        max_depth: Optional[int] = ...,
        approve_timeout_ms: Optional[int] = ...,
    ) -> "EnrollmentServeHandle":
        """Operator-side, approver-gated enrollment: each valid join request
        is passed to ``approver`` (sync or async) and admitted only on an
        explicit ``True``. A denial, raise or timeout (default 300 s) answers
        a coded rejection and does not burn the invite. Serves enrollment
        only (no renewal). (Requires ``delegation``.)

        ``approver`` may return a ``bool`` or any ``Awaitable[bool]``. The
        timeout cannot stop a synchronous approver already running: it keeps
        its worker thread until it returns, and its late answer is ignored.
        Use a coroutine function for an approver that prompts a human — it
        is cancelled at the timeout. ``approve_timeout_ms`` must be >= 1."""
        ...
    def ensure_attached(self, rendezvous: str) -> None:
        """Make sure there is a working session to the node ``rendezvous``
        names (``addr|noise_pubkey|node_id``), re-dialing only when needed —
        call it when a paired machine may have restarted. After a restart the
        far side can take up to three heartbeat intervals to accept; ``renew``
        already does this. (Requires the ``delegation`` feature.)"""
        ...
    def renew(self, enrollment: "DeviceEnrollment") -> DelegationChain:
        """Device-side renewal: refresh the grant carried by ``enrollment`` over
        the mesh, returning the verified fresh ``root -> device`` chain. This
        node must be ``start()``ed + ``permissive_channels=True``. (Requires
        ``delegation``.)"""
        ...
    def publish_tools(
        self,
        tools: List[Tuple[str, Optional[str], str]],
        callback: Any,
        version: str = ...,
        owner_origin: Optional[int] = ...,
        allow_any_caller: bool = ...,
    ) -> "LocalPublicationHandle":
        """Publish this node's OWN local tools as mesh capabilities (V2 Phase 2)
        — the inverse of ``net wrap``. ``tools`` is a list of
        ``(name, description|None, input_schema_json)`` (the input schema as a
        JSON string). ``callback`` is an **async** callable
        ``async (tool_name: str, args_json: str) -> str | tuple[str, bool]``
        invoked on a remote call; its return is the tool's text output (a
        ``(text, is_error)`` tuple flags a tool-level error). A consumer
        discovers + invokes these through the ordinary
        :class:`AsyncCapabilityGateway`. ``owner_origin`` scopes admission (an
        ``origin_hash`` admits only that caller; ``None`` admits only **this
        node itself** — the fail-closed default). Pass
        ``allow_any_caller=True`` to explicitly admit every mesh peer
        (overrides ``owner_origin``; gate invocations yourself, e.g. with an
        approval callback). Hold the returned handle to keep the tools
        published. This node must be ``start()``ed + ``permissive_channels=True``.
        (Requires the ``publish`` feature.)"""
        ...
    def serve_a2a(self, callback: Any) -> "A2aServeHandle":
        """Serve the agent-to-agent (A2A) task lifecycle (V2 Phase 3), backed by
        a Python **async** task executor ``callback``
        ``async (task_id: str, prompt: str, context_refs: list[str],
        tags: list[str]) -> str`` returning the result's artifact ref. Hold the
        returned handle to keep accepting tasks. This node must be ``start()``ed.
        (Requires the ``a2a`` feature.)"""
        ...
    def submit_task(
        self,
        target_node_id: int,
        prompt: str,
        context_refs: List[str] = ...,
        tags: List[str] = ...,
        *,
        task_id: Optional[str] = None,
        service: Optional[str] = None,
        revision: Optional[str] = None,
    ) -> str:
        """Hand off a task to the executor at ``target_node_id``: ``prompt`` plus
        optional Datafort ``context_refs`` (the executor doesn't share your
        memory) and routing ``tags``. Returns the accepted task id; raises if the
        executor rejected it. The node must already be connected to
        ``target_node_id``. (Requires the ``a2a`` feature.)

        ``task_id`` retains a caller-chosen id instead of the random one a brief
        mints (``None`` = random) — a retained id is what makes a submission
        idempotent on a provider keeping durable admission records: the caller
        that lost a reply re-submits the *same* id and converges on the original
        admission. ``service`` + ``revision`` (both or neither) name a catalog
        entry on a provider served with
        :meth:`PaymentProvider.serve_a2a_configured`; the free
        :meth:`serve_a2a` path ignores them."""
        ...
    def describe_a2a(self, target_node_id: int) -> str:
        """What ``target_node_id`` serves, as a JSON array of ``A2aOffer``
        objects — ``{service_id, revision, description?, pricing_terms?, bounds,
        reservation_ttl_secs, reservation_retention_secs, retention_secs}`` per
        configured service. Uncharged, and the only sanctioned way to learn a
        price: a payment commitment is computed against the offer, so a caller
        that paid against one can prove which one. A node serving the legacy
        free path (:meth:`serve_a2a`) has no describe service and raises.
        (Requires the ``a2a`` feature.)"""
        ...
    def submit_task_paid(self, prepared_json: str, proof_json: str) -> str:
        """Submit a prepared, paid task: the brief from ``prepared_json`` (a
        ``PreparedTask`` document — the ``prepared`` field of
        :meth:`CapabilityGateway.prepare_task`'s result) with the quote id and
        binding signature from ``proof_json`` (a ``TaskPaymentProof`` — the
        ``proof`` field of :meth:`CapabilityGateway.purchase_task`'s), sent to
        the provider node the reservation lives on. Returns the accepted task
        id.

        The **raw** verb: it keeps no records. Use
        :meth:`CapabilityGateway.submit_task` for the durable attempt. Safe to
        re-send — admission is idempotent per purchase, so a lost reply is
        recovered by submitting the same proof rather than buying another.

        Raises :class:`PaymentRefused` on a payment or admission refusal
        (``args`` = ``(message, schematic_json | None)``). (Requires the
        ``a2a`` feature.)"""
        ...
    def task_status(self, target_node_id: int, task_id: str) -> Optional[str]:
        """The executor's status for ``task_id`` as a JSON string
        (``{brief, state, updated_at}``), or ``None`` if unknown. (Requires the
        ``a2a`` feature.)"""
        ...
    def cancel_task(self, target_node_id: int, task_id: str) -> bool:
        """Cancel ``task_id`` on the executor; returns whether it was in flight.
        The executor's coroutine is cancelled — the remote work stops. (Requires
        the ``a2a`` feature.)"""
        ...

    def push_to(self, peer_addr: str, json: str) -> bool:
        """Send a raw JSON payload to a direct peer address."""
        ...
    def poll(self, limit: int) -> List[StoredEvent]:
        """Drain up to `limit` received events across **every** shard,
        sweeping from a rotating start shard so a busy shard can't starve
        the others. Events are not returned in shard order."""
        ...

    def add_route(self, dest_node_id: int, next_hop_addr: str) -> None:
        """Add a routing table entry."""
        ...
    def keep_attached(self, peer_node_id: int) -> bool:
        """Keep ``peer_node_id`` attached: redial it whenever its session is
        missing, quiet, suspected, replaced or moved. ``False`` when this node
        never dialed it (see ``keep_attached_via``)."""
        ...
    def keep_attached_via(self, peer_node_id: int, via: str, peer_public_key: str) -> None:
        """``keep_attached``, dialing the peer at ``via`` with its hex-encoded
        Noise public key."""
        ...
    def release_attached(self, peer_node_id: int) -> bool:
        """Stop keeping ``peer_node_id`` attached; its session stays."""
        ...
    def attached_peers(self) -> List[int]:
        """The peers this node keeps attached, ascending."""
        ...
    def peer_count(self) -> int: ...
    def discovered_nodes(self) -> int: ...
    def open_stream(
        self,
        peer_node_id: int,
        stream_id: int,
        reliability: Optional[str] = None,
        window_bytes: int = 65536,
        fairness_weight: int = 1,
    ) -> "NetStream":
        """Open (or look up) a stream to a connected peer. Repeated
        calls for the same `(peer_node_id, stream_id)` are idempotent;
        first-open wins."""
        ...
    def close_stream(self, peer_node_id: int, stream_id: int) -> None:
        """Close a stream. Idempotent."""
        ...
    def open_stream_terminals(self, stream_id: int) -> StreamTerminals:
        """Be told when ``stream_id`` ends for good on this node, with any
        peer: its send half failed, or its receive half was abandoned.

        Raises ``RuntimeError`` if the stream is being watched already.
        """
        ...

    def open_stream_inbox(self, stream_id: int, capacity: int = 4096) -> StreamInbox:
        """Receive every event on ``stream_id`` with its authenticated sender."""
        ...
    def send_on_stream(self, stream: "NetStream", events: List[bytes]) -> None:
        """Send a batch of events on a stream. Raises
        `BackpressureError` if the window is full, `NotConnectedError`
        if the peer session is gone.

        Raises `ValueError` when any ONE event is larger than the
        stream can carry to its peer. The message names both numbers
        — the refused event's size and the limit that applied, which
        is 8104 (`MAX_PAYLOAD_SIZE` minus the event frame's 4-byte
        length prefix) for a peer that does not reassemble fragments
        and the eight-packet fragmentation ceiling for one that does
        — because a caller that cannot see the limit has no way to
        discover its send bound except by being refused. Nothing in
        the batch is sent: the check runs before the peer is even
        resolved. It is not a transport fault and retrying cannot
        help, so `ValueError` rather than `RuntimeError`; split the
        payload, or carry it on a producer that fragments."""
        ...
    def send_with_retry(
        self,
        stream: "NetStream",
        events: List[bytes],
        max_retries: int = 8,
    ) -> None:
        """Retry `BackpressureError` with 5–200 ms exponential backoff
        up to `max_retries` times. Transport errors propagate, and so
        does the oversize `ValueError` — it is the payload, not the
        window, so no number of retries clears it."""
        ...
    def send_blocking(self, stream: "NetStream", events: List[bytes]) -> None:
        """Retry until the send succeeds or the ~13-minute upper bound
        is hit. Releases the GIL while waiting. Only
        `BackpressureError` is absorbed; the oversize `ValueError`
        propagates immediately."""
        ...
    def stream_stats(
        self, peer_node_id: int, stream_id: int
    ) -> Optional["NetStreamStats"]:
        """Per-stream stats snapshot; `None` if the stream isn't open."""
        ...

    def shutdown(self) -> None:
        """Graceful shutdown. Idempotent."""
        ...

    def __enter__(self) -> "NetMesh": ...
    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> bool: ...
    def __repr__(self) -> str: ...
    def register_channel(
        self,
        name: str,
        *,
        visibility: Optional[str] = None,
        reliable: Optional[bool] = None,
        require_token: Optional[bool] = None,
        token_roots: Optional[list[bytes]] = None,
        priority: Optional[int] = None,
        max_rate_pps: Optional[int] = None,
        publish_caps: Optional[dict] = None,
        subscribe_caps: Optional[dict] = None,
    ) -> None:
        """Register a channel on this node. Subscribers are validated
        against this config before being added to the roster.

        ``publish_caps`` / ``subscribe_caps`` are ``CapabilityFilter``
        dicts (same shape as the ``filter`` argument to
        :meth:`find_nodes`) that restrict who may publish or subscribe
        based on the other node's announced capabilities.

        ``require_token`` gates publish/subscribe on a valid token
        chain; on its own (no ``token_roots``) it fails closed.
        ``token_roots`` is a list of 32-byte entity ids whose signature
        may root a presented chain — set it to anchor the channel's
        root of trust.

        Raises ``ChannelError`` for invalid names / visibility."""
        ...
    def subscribe_channel(
        self,
        publisher_node_id: int,
        channel: str,
        token: Optional[bytes] = None,
    ) -> None:
        """Subscribe to `channel` on `publisher_node_id`.

        Optional ``token`` is the serialized ``PermissionToken`` bytes
        (169 bytes) — attach it when the publisher set
        ``require_token=True`` on the channel, or when the caller's
        caps don't satisfy ``subscribe_caps`` on their own.

        Raises ``ChannelAuthError`` for unauthorized rejections,
        ``ChannelError`` for other rejection / transport failures, and
        ``TokenError`` if ``token`` is malformed or has a bad
        signature."""
        ...
    def unsubscribe_channel(self, publisher_node_id: int, channel: str) -> None:
        """Idempotent counterpart of `subscribe_channel`."""
        ...
    def publish(
        self,
        channel: str,
        payload: bytes,
        *,
        reliability: Optional[str] = None,
        on_failure: Optional[str] = None,
        max_inflight: Optional[int] = None,
        max_wait_ms: Optional[int] = None,
    ) -> dict:
        """Fan one payload to every subscriber. Returns a
        `PublishReport` dict: `{attempted, delivered, errors}` where
        `errors` is a list of `{node_id, message}`.

        `max_wait_ms` is how long to wait for a subscriber whose send window
        is full, before it counts as failed; 0 never waits. By default a
        reliable publish waits up to 5 seconds, a fire-and-forget one not at
        all."""
        ...

    def poll_shard(self, shard_id: int, limit: int) -> list[StoredEvent]:
        """Drain one ingestion shard, up to `limit` events.

        The receive half of the channel surface: a published event lands
        on the shard derived from its stream id, so a consumer polls
        every shard. `StoredEvent.raw` is the payload itself."""
        ...

    @staticmethod
    def join_open(
        mesh: str,
        app: str,
        *,
        profile: Optional[str] = None,
        state_dir: Optional[Union[str, os.PathLike[str]]] = None,
        bind_addr: Optional[str] = None,
        wait_ms: Optional[int] = None,
    ) -> "NetMesh":
        """Put this program on an open mesh: find or make its identity there,
        start its node and attach it to a hub.

        `mesh` is the name of a mesh joined on this machine (by the CLI too),
        or ``<descriptor file or text>#<root key>``. `app` names the program
        there, in 1-64 characters of ``[A-Za-z0-9._-]``; the identity is kept
        under that name and used the next time. The mesh key is public, so
        anyone may be on the other end: whatever the node serves, strangers can
        call. Raises ``ValueError`` when `mesh` or `app` cannot be used, and
        ``RuntimeError`` when no hub answers within `wait_ms` (20 seconds) or
        another process runs as `app`."""

    def open_mesh_status(self) -> Optional[Dict[str, Any]]:
        """How a `join_open` node stands on its mesh: the ``mesh``'s name, the
        node id of the ``hub`` it is attached to (``None`` while there is
        none) and the last ``error``. ``None`` for any other node."""

    def ensure_session(self, node_id: int, timeout_ms: int = 10_000) -> str:
        """Make sure there is a session with `node_id` before talking to it: a
        node learned of through a hub is reachable even though none was ever
        opened. Tries it directly, then through the hub. Returns
        ``"existing"``, ``"direct"`` or ``"relayed"``. The node has to have
        announced its Noise key, as every node on an open mesh does."""

    def prove_identity_to(self, peer_node_id: int) -> None:
        """Prove to `peer_node_id`, on the current session, that this node
        holds its identity's key. A provider that lets in only the callers
        it lists needs it before a direct call; the capability gateway does
        it by itself. A new session needs it again."""

    def announce_capabilities(self, caps: dict) -> None:
        """Broadcast `caps` to every directly-connected peer and
        self-index so :meth:`find_nodes` matches. Multi-hop
        propagation is deferred — peers more than one hop away do
        not see the announcement. See ``SDK_SECURITY_SURFACE_PLAN.md``
        for the capability dict shape (hardware, software, models,
        tools, tags, limits)."""
        ...

    def capabilities_of(self, node_id: int) -> Optional[Dict[str, Any]]:
        """``node_id``'s capability set as this node has discovered it:
        ``{"node_id", "tags", "metadata", "complete"}``, or ``None`` when
        nothing is known of the node. ``complete`` is False only for a
        peer announcing as capability parts whose current era has not
        fully arrived (capability parts, slice 6)."""
        ...

    def find_capabilities(self, filter: dict) -> List[Dict[str, Any]]:
        """:meth:`find_nodes` with each match's snapshot and
        ``complete`` flag, as :meth:`capabilities_of` returns it."""
        ...

    def find_nodes(self, filter: dict) -> list[int]:
        """Query the local capability index. Returns node ids
        (including own when the filter matches this node's own
        announcement) whose latest announcement matches `filter`.
        Filter shape mirrors `CapabilityFilter`: ``require_tags``,
        ``require_models``, ``require_tools``, ``min_memory_gb``,
        ``require_gpu``, ``gpu_vendor``, ``min_vram_gb``,
        ``min_context_length``, ``require_modalities``."""
        ...

    def find_nodes_scoped(self, filter: dict, scope: dict) -> list[int]:
        """Scoped variant of :meth:`find_nodes`. `scope` is a dict
        derived from each peer's ``scope:*`` reserved tags:
        ``{"kind": "any" | "global_only" | "same_subnet" | "tenant" |
        "tenants" | "region" | "regions", ...}`` (``camelCase`` kinds
        are accepted too), with the selector under ``tenant`` /
        ``tenants`` / ``region`` / ``regions``.

        Untagged peers stay visible under most filters by design;
        peers tagged ``scope:subnet-local`` only show up under
        ``{"kind": "same_subnet"}``. A kind that requires a selector
        and does not get one raises rather than widening the query."""
        ...

    def find_best_node(self, requirement: dict) -> Optional[int]:
        """Highest-scoring node for a placement `requirement`, or
        ``None`` when nothing matches.

        Where :meth:`find_nodes` returns every match, this returns one
        winner. `requirement` is
        ``{"filter": {...}, "prefer_more_memory": 0.0,
        "prefer_more_vram": 0.0, "prefer_faster_inference": 0.0,
        "prefer_loaded_models": 0.0}`` — every key optional, a missing
        filter matching every publisher and a missing weight meaning
        that axis is not consulted. Weights must be finite numbers;
        finite values outside ``[0.0, 1.0]`` are clamped, ``nan`` and
        ``inf`` raise ``ValueError``.

        Ties — including the no-weights case — resolve to the lowest
        matching node id. ``None`` means no match; ``0`` is a real
        node id, so test against ``None``, not truthiness."""
        ...

    def find_best_node_scoped(self, requirement: dict, scope: dict) -> Optional[int]:
        """Scoped variant of :meth:`find_best_node`, with the scope
        semantics of :meth:`find_nodes_scoped`. Scope narrows the
        candidate set before scoring, so a peer outside the scope
        cannot win on capacity."""
        ...
    def capability_aggregate(
        self,
        matcher_json: Optional[str],
        group_by_json: str,
        aggregation_json: str,
    ) -> List[Dict[str, Any]]:
        """Bucketed aggregation over the local capability fold
        (``Fold::aggregate``). Arguments are JSON-encoded tagged unions;
        ``net_sdk.capability_aggregation`` builds them. ``matcher_json =
        None`` walks every entry. Returns rows sorted by bucket key."""
        ...
    def capability_capacity_ranking(
        self,
        query_json: str,
        rtt_map: Optional[Dict[int, int]] = None,
    ) -> List[Dict[str, Any]]:
        """Per-bucket capacity ranking over the local capability fold
        (``Fold::capacity_ranking``), sorted by available capacity.
        ``query_json`` is a JSON-encoded ``CapacityQuery``; ``rtt_map``
        optionally maps node id to RTT for the query's RTT filter."""
        ...

    # -- Shard routing ----------------------------------------------
    def num_shards(self) -> int:
        """Number of shards inbound stream traffic is spread across.
        Inbound events land on ``stream_id % num_shards``."""
        ...
    def shard_for_stream(self, stream_id: int) -> int:
        """The inbound shard a given stream's events land on; pair with
        :meth:`poll_shard` to read one stream."""
        ...

    # -- Gang-claim scheduler ---------------------------------------
    def publish_island_topology(
        self,
        id: int,
        units: List[int],
        capabilities: List[str],
        load: float,
        p50_latency_us: int,
    ) -> int:
        """Publish this node's island-topology record (host forced to
        this node), self-indexed then broadcast. Returns the peer
        count. ``capabilities`` are resident tags (e.g. ``"model:<hex>"``)."""
        ...
    def match_islands(
        self,
        tags_all: List[str],
        tags_any: List[str] = ...,
        tag_groups_all: List[List[str]] = ...,
        region: Optional[str] = None,
        min_units: Optional[int] = None,
        max_load: Optional[float] = None,
        max_p50_latency_us: Optional[int] = None,
        require_all: List[str] = ...,
        require_any: List[str] = ...,
        selection: Optional[str] = None,
        load_band_target: Optional[float] = None,
        prefer_capability: Optional[str] = None,
    ) -> List[int]:
        """Match islands against the criteria over this node's folds
        (read-only; no claim). Best island first."""
        ...
    def reserve_island(self, island: int, until_unix_us: int) -> str:
        """Reserve ``island`` until ``until_unix_us`` (wall-clock
        micros). Returns ``"won"`` / ``"lost"``.

        Not a lock: ``"won"`` means this node had heard of no other
        holder. Another node that claimed at the same time can hold the
        island too, and neither is told. For one holder at a time there is
        ``claim_island_exclusive``."""
        ...
    def release_island(self, island: int) -> str:
        """Release ``island``. Returns ``"won"`` / ``"lost"``
        (``"lost"`` if this node wasn't the holder)."""
        ...
    def claim_island(
        self,
        tags_all: List[str],
        until_unix_us: int,
        tags_any: List[str] = ...,
        tag_groups_all: List[List[str]] = ...,
        region: Optional[str] = None,
        min_units: Optional[int] = None,
        max_load: Optional[float] = None,
        max_p50_latency_us: Optional[int] = None,
        require_all: List[str] = ...,
        require_any: List[str] = ...,
        selection: Optional[str] = None,
        load_band_target: Optional[float] = None,
        prefer_capability: Optional[str] = None,
    ) -> Optional[int]:
        """Match + reserve the first available island in one call.
        Returns its id, or ``None`` when nothing matched / all
        contended. Not a lock, as for ``reserve_island``."""
        ...
    def claim_island_exclusive(
        self,
        tags_all: List[str],
        tags_any: List[str] = ...,
        tag_groups_all: List[List[str]] = ...,
        region: Optional[str] = None,
        min_units: Optional[int] = None,
        max_load: Optional[float] = None,
        max_p50_latency_us: Optional[int] = None,
        require_all: List[str] = ...,
        require_any: List[str] = ...,
        selection: Optional[str] = None,
        load_band_target: Optional[float] = None,
        prefer_capability: Optional[str] = None,
    ) -> Optional[ExclusiveIsland]:
        """Match islands and hold the first one that no other node holds, for
        work that must not run twice. ``None`` when nothing matched or all of it
        is taken. Raises :class:`TooFewVotersError` if too few of the island's
        voters answered."""
        ...

    # -- Placement filters ------------------------------------------
    def register_placement_filter(
        self, id: str, predicate: Callable[..., Any]
    ) -> bool:
        """Register a placement-filter predicate under ``id``. ``False``
        if ``id`` is already registered; see
        ``net_sdk.placement_filter_from_fn``."""
        ...
    def unregister_placement_filter(self, id: str) -> bool:
        """Drop the registration under ``id``; ``True`` if it existed."""
        ...
    def has_placement_filter(self, id: str) -> bool: ...

    # -- Tools (requires the `tool` build) --------------------------
    def list_tools(self) -> str:
        """JSON-encoded list of tool descriptors; ``net.tool.list_tools``
        parses it."""
        ...
    def watch_tools(self, interval_ms: Optional[int] = None) -> AsyncToolWatchIter:
        """Event-driven watch over the local tool view; yields one
        JSON-encoded ``ToolListChange`` per change. ``interval_ms`` is a
        debounce ceiling, not a poll cadence."""
        ...

    # -- A2A organization identity ----------------------------------
    def set_a2a_org_caller(self, org_client: Optional[OrgClient] = None) -> None:
        """Install (or clear with ``None``) the organization identity
        A2A calls act under. Install ``None`` before ``shutdown()``."""
        ...
    def a2a_org_caller(self) -> Optional[Tuple[bytes, bytes]]:
        """The installed ``(acting_org, caller)`` ids, or ``None``."""
        ...

    # -- NAT traversal (requires the `nat-traversal` build) ---------
    def nat_type(self) -> str:
        """This node's NAT classification: ``"open" | "cone" | "symmetric" |
        "unknown"``. ``"unknown"`` until the background classifier has run
        (after ``start()``, with at least 2 peers), unless
        :meth:`set_reflex_override` (or the ``reflex_override`` constructor
        option) is set: that skips classification and reports ``"open"``
        immediately."""
        ...
    def reflex_addr(self) -> Optional[str]:
        """This node's public ``ip:port`` as a peer observed it, or ``None``
        before classification has produced an observation. A reflex
        override supplies it immediately."""
        ...
    def peer_nat_type(self, peer_node_id: int) -> str:
        """The NAT classification ``peer_node_id`` last advertised, or
        ``"unknown"`` if it hasn't announced one."""
        ...
    def probe_reflex(self, peer_node_id: int) -> str:
        """Send one reflex probe to ``peer_node_id``; returns the public
        ``ip:port`` it observed. Raises ``RuntimeError`` with a
        ``traversal: <kind>`` message (``reflex-timeout``,
        ``peer-not-reachable``, ``transport``)."""
        ...
    def reclassify_nat(self) -> None:
        """Re-run the classification sweep now (e.g. after a suspected NAT
        rebind). No-op with fewer than 2 peers. Raises ``RuntimeError`` only
        on a node that has been shut down."""
        ...
    def set_reflex_override(self, external: str) -> None:
        """Pin this node's public reflex to ``external`` (``"ip:port"``);
        classification is skipped. Raises ``ValueError`` if it doesn't
        parse."""
        ...
    def clear_reflex_override(self) -> None:
        """Drop a reflex override; the classifier resumes. No-op when none
        is set."""
        ...
    def traversal_stats(self) -> dict:
        """Cumulative NAT-traversal counters — the full stage-5
        snapshot. Keys: ``punches_attempted``,
        ``punches_succeeded``, ``punches_failed`` (derived),
        ``relay_fallbacks``, ``punch_timeouts``,
        ``punch_rejections``, ``rendezvous_no_relay``,
        ``upgrades_attempted``, ``upgrades_succeeded``,
        ``upgrades_deferred_busy``, ``port_mapping_active``
        (bool), ``port_mapping_external`` (str | None),
        ``port_mapping_renewals``. Monotonic; never reset."""
        ...

    def connect_direct(
        self, peer_node_id: int, peer_public_key: str, coordinator: int
    ) -> None:
        """Establish a session via the rendezvous path with
        ``coordinator`` mediating. Optimization, not correctness —
        always resolves (punch-failed falls back to the routed
        handshake); inspect :meth:`traversal_stats` to distinguish
        outcomes."""
        ...

    def connect_direct_auto(self, peer_node_id: int, peer_public_key: str) -> None:
        """Like :meth:`connect_direct`, but auto-selects the
        rendezvous coordinator. Raises ``RuntimeError`` with
        ``traversal: rendezvous-no-relay`` when a punch-needing
        pair has no coordinator candidate — the caller stays on
        the routed path."""
        ...

class BackpressureError(Exception):
    """Raised when a stream's in-flight window is full. The event was
    NOT sent — the caller decides drop / retry / buffer."""

class NotConnectedError(Exception):
    """Raised when a stream's peer session is gone (disconnected,
    never connected, or the stream was closed)."""

class SessionSupersededError(Exception):
    """Raised when the stream handle's session has been replaced by a
    successor incarnation of the same peer (S5-R12). Distinct from
    `NotConnectedError`: the peer is connected and the stream id may
    even be open — on a different session, with its own credit,
    sequence space and reliability config. Never retryable with the
    same handle; re-open against the current session."""

class ChannelError(Exception):
    """Raised when a channel operation fails for a non-auth reason:
    invalid name / visibility, unknown channel, rate limit,
    transport failure. Auth rejections raise `ChannelAuthError`
    (subclass of this class)."""

class CapabilityAnnounceRefused(RuntimeError):
    """An announce refused the capability set it was given; nothing was
    changed (capability parts, slice 6). ``str(e)`` is the Rust-owned
    ``announce_refused:<kind>: <message>`` wire string;
    ``announce_refusal_kind(str(e))`` returns its kind. The shared fixture
    is ``tests/cross_lang_capability/announce_refusal_vectors.json``."""

def announce_refusal_kind(wire: str) -> Optional[str]:
    """Rust's classification of an announce-refusal message: its kind, or
    ``None`` when ``wire`` is not one this build knows."""
    ...

class ChannelAuthError(ChannelError):
    """Subclass of `ChannelError`. Raised when a Subscribe /
    Unsubscribe request is rejected because the publisher's ACL
    denied the subscriber."""

class IdentityError(Exception):
    """Raised for malformed inputs at the identity layer (wrong
    seed length, invalid entity id, unknown scope, etc.). Token-
    validity failures raise `TokenError` instead."""

class TokenError(Exception):
    """Raised when a `PermissionToken` fails validation. The
    exception message has the form ``token: <kind>`` where
    ``<kind>`` is one of ``invalid_signature`` |
    ``not_yet_valid`` | ``expired`` | ``delegation_exhausted`` |
    ``delegation_not_allowed`` | ``not_authorized`` |
    ``invalid_format``. Programmatic callers parse it via
    ``str(e).removeprefix("token: ")``."""

class Identity:
    """ed25519 keypair + local token cache. Cheap to use from
    multiple threads — both inner members are `Arc`-backed on
    the Rust side.

    Persist via :meth:`to_bytes` (the 32-byte ed25519 seed) and
    reload with :meth:`from_seed` / :meth:`from_bytes` on
    subsequent runs. Treat the seed as secret material.
    """

    @staticmethod
    def generate() -> "Identity":
        """Generate a fresh ed25519 identity."""
        ...
    @staticmethod
    def from_seed(seed: bytes) -> "Identity":
        """Load from a caller-owned 32-byte ed25519 seed."""
        ...
    @staticmethod
    def from_bytes(data: bytes) -> "Identity":
        """Alias for :meth:`from_seed`."""
        ...
    def to_bytes(self) -> bytes:
        """Serialize as the 32-byte seed. Treat as secret.

        **Key-only.** The seed carries no issuer generation, so an
        issuer that has rotated and comes back through
        :meth:`from_seed` / :meth:`from_bytes` starts at generation 0 —
        below its own published floor, unable to mint anything a
        verifier accepts. Use :meth:`to_state_bytes` /
        :meth:`from_state_bytes` for anything that rotates."""
        ...
    @property
    def issuer_generation(self) -> int:
        """This issuer's credential epoch, stamped on every token
        :meth:`issue_token` mints.

        A verifier rejects that token once its ``RevocationRegistry``
        floor for this entity exceeds this value."""
        ...
    def at_generation(self, next: int) -> "Identity":
        """The same key at a later generation, as a **new** Identity.

        This one is unchanged, so rotation is explicit at the call site
        rather than something that happens to a caller mid-issuance.

        ``next == issuer_generation`` is accepted and idempotent at
        every generation including ``2**32 - 1``, so re-applying a
        persisted generation on restart is never an error. Going
        backwards raises :class:`IdentityError`. There is no generation
        above ``2**32 - 1`` to name, so an issuer there can re-apply but
        not advance; past that, rotate the key.

        Rotation order: build the generation-N identity, persist
        :meth:`to_state_bytes` atomically and durably, distribute
        verifier floor N, then issue. Publishing floor N before the
        state is durable leaves a crashed issuer announcing a floor it
        cannot satisfy."""
        ...
    def to_state_bytes(self) -> bytes:
        """Serialize the full issuer state: version, seed, generation.

        **Secret material**, exactly like :meth:`to_bytes` — these bytes
        contain the ed25519 signing seed. Encrypt at rest and write
        atomically; a torn write here is an issuer that cannot come
        back."""
        ...
    @staticmethod
    def from_state_bytes(data: bytes) -> "Identity":
        """Restore an issuer — key *and* generation — from
        :meth:`to_state_bytes`.

        The restart path for anything that rotates. Raises
        :class:`IdentityError` on a wrong length or a version this build
        does not understand: a partial parse of credential state is how
        an issuer silently comes back on the wrong epoch."""
        ...
    @property
    def entity_id(self) -> bytes:
        """Ed25519 public key (32 bytes)."""
        ...
    @property
    def origin_hash(self) -> int:
        """Derived 64-bit origin hash used in packet headers."""
        ...
    @property
    def node_id(self) -> int:
        """Derived 64-bit node id used for routing / addressing."""
        ...
    @property
    def token_cache_len(self) -> int:
        """Number of cached tokens (testing aid)."""
        ...
    def sign(self, message: bytes) -> bytes:
        """Sign arbitrary bytes. Returns 64-byte ed25519 signature."""
        ...
    def issue_token(
        self,
        subject: bytes,
        scope: List[str],
        channel: str,
        ttl_seconds: int,
        delegation_depth: int = 0,
    ) -> bytes:
        """Issue a scoped token to ``subject`` (32-byte entity id).
        Scope is a subset of ``['publish', 'subscribe', 'admin', 'wildcard',
        'delegate']``. Returns the 169-byte serialized
        ``PermissionToken``."""
        ...
    def install_token(self, token: bytes) -> None:
        """Install a received token. Signature is verified on
        insert; raises :class:`TokenError` on bad signature or
        malformed bytes."""
        ...
    def lookup_token(self, subject: bytes, channel: str) -> Optional[bytes]:
        """Look up a cached token by ``(subject, channel)``.
        Returns ``None`` if no exact-channel token is cached."""
        ...

def parse_token(token: bytes) -> dict:
    """Parse a serialized token into a dict. Raises
    :class:`TokenError` on bad length / structure. Does NOT
    verify the signature — use :func:`verify_token` for that."""
    ...

def verify_token(token: bytes) -> bool:
    """Verify the ed25519 signature. ``True`` = valid. Does NOT
    check time-bound validity — see :func:`token_is_expired`."""
    ...

def verify_signature(entity_id: bytes, message: bytes, signature: bytes) -> bool:
    """Verify a detached ed25519 signature against a 32-byte entity id.

    The verifying half of :meth:`Identity.sign`. Strict verification:
    the malleable ``(R, S + L)`` variant is rejected, so one logical
    message cannot appear under two byte encodings.

    ``True`` when the signature is valid for this exact
    ``(entity_id, message)`` pair, ``False`` when it is not. Raises
    :class:`IdentityError` only on a malformed argument — a
    wrong-length entity id or signature — so ``False`` means "this did
    not verify", never "you called it wrong"."""
    ...

def token_is_expired(token: bytes) -> bool:
    """``True`` if the token's ``not_after`` has passed (host
    wall-clock)."""
    ...

def delegate_token(
    signer: Identity,
    parent: bytes,
    new_subject: bytes,
    restricted_scope: List[str],
) -> bytes:
    """Delegate a token to a new subject. The ``parent`` token
    must include ``'delegate'`` scope and have
    ``delegation_depth > 0``; the ``signer`` must be the subject
    of the parent token."""
    ...

def stream_id_from_label(label: str) -> int:
    """The stream id a label names — the browser leaf's derivation."""
    ...

def channel_hash(channel: str) -> int:
    """Hash a channel name to its canonical 64-bit substrate identifier.

    Used as the ACL/storage/config key (matches the ``channel_hash``
    field on ``PermissionToken``). The wire ``NetHeader`` fast-path
    hint is the low 16 bits of this value.
    """
    ...

def normalize_gpu_vendor(vendor: str) -> str:
    """Normalize a GPU vendor string to canonical lowercase:
    ``nvidia | amd | intel | apple | qualcomm | unknown``. Unknown
    inputs collapse to ``"unknown"``. Matches the NAPI helper so TS
    and Python callers produce identical announcement payloads."""
    ...

# =============================================================================
# Delegated agent identity (`HERMES_INTEGRATION_PLAN.md` Phase 3). Present iff
# the module was built with the `delegation` feature (default in the wheel).
# H8: takes/returns opaque `Identity` handles + public entity-ids; private
# seeds never cross into Python.
# =============================================================================

GATEWAY_DELEGATION_CHANNEL: str
"""The well-known channel every gateway delegation binds to (never actually
published to). The deriver and the verifier both agree on it."""

def derive_child_identity(parent: Identity, label: str) -> Identity:
    """Derive a stable child ``Identity`` handle from ``parent`` under
    ``label`` (deterministic blake3 KDF over the parent seed), so a
    machine / gateway identity is reproducible across restarts from the
    root alone. The returned handle owns its keypair; the private seed is
    never exposed. ``label`` namespaces siblings, e.g. ``"machine:hostA"``
    vs ``"gateway:hostA:hermes"``."""
    ...

def default_revocation_store_path() -> Optional[str]:
    """The per-user default revocation-store path — the same file a
    ``net wrap --owner-root`` provider honors and ``net identity revoke``
    writes — or ``None`` if neither a data-local nor a home directory resolves.
    Pass it (or the ``NET_MESH_REVOCATION_STORE`` override) to
    :meth:`RevocationRegistry.load_from_store`."""
    ...

class RevocationRegistry:
    """Shared per-issuer revocation floor. Bumping an issuer's floor
    invalidates every outstanding delegation from that issuer — including
    delegated children — the moment :meth:`DelegationChain.verify` next
    runs. One registry is shared by a gateway and all its subagents."""

    def __init__(self) -> None: ...
    def revoke_below(self, issuer: bytes, generation: int) -> None:
        """Set ``issuer``'s floor to ``generation``; tokens with a lower
        ``issuer_generation`` are rejected next verify. Monotonic."""
        ...
    def revoke(self, issuer: bytes) -> None:
        """Revoke every generation-0 delegation from ``issuer`` (floor ->
        1). Revoking a *machine* identity kills its gateway chain and that
        gateway's subagents, while another machine's chain is untouched."""
        ...
    def floor(self, issuer: bytes) -> int:
        """Current revocation floor for ``issuer`` (0 if never revoked)."""
        ...
    def load_from_store(self, path: str) -> None:
        """Reload the machine-shared revocation floors at ``path`` into this
        registry (monotonic — floors only rise, so re-loading is idempotent). A
        missing store file is a no-op; an unreadable/corrupt store raises. Lets a
        caller's self-check observe an operator's ``net identity revoke`` (the
        same file a ``net wrap --owner-root`` provider honors), so a revoked chain
        fails :meth:`DelegationChain.verify` on the caller side too. Use
        :func:`default_revocation_store_path` for ``path``."""
        ...

class DelegationChain:
    """A ``root -> ... -> leaf`` delegation chain that attributes a
    capability invocation to the terminal agent identity. Build with
    :meth:`derive_gateway`, extend per-task with :meth:`extend_to_subagent`,
    check with :meth:`verify`."""

    @staticmethod
    def derive_gateway(
        root: Identity,
        machine: Identity,
        gateway: Identity,
        ttl_seconds: int,
        max_depth: Optional[int] = ...,
    ) -> "DelegationChain":
        """Build a ``root -> machine -> gateway`` chain. ``root`` and
        ``machine`` sign their delegations; only ``gateway``'s public
        entity-id is used. ``ttl_seconds`` is the grant lifetime (the whole
        chain expires together); ``max_depth`` (default 4) leaves room for
        subagent hops."""
        ...
    def extend_to_subagent(
        self, leaf_signer: Identity, subagent: bytes
    ) -> "DelegationChain":
        """Extend with a ``... -> subagent`` link signed by the current
        leaf's owner (``leaf_signer``, whose entity-id must equal the
        chain's current leaf subject). Returns a new chain; the original is
        unchanged."""
        ...
    def verify(
        self,
        presenter: bytes,
        root: bytes,
        registry: RevocationRegistry,
        skew_seconds: int = 0,
    ) -> bool:
        """``True`` if the chain still authorizes an invocation by
        ``presenter``, anchored at ``root``, honoring ``registry``. Returns
        ``False`` (never raises) when expired, revoked, rooted elsewhere, or
        presented by the wrong identity."""
        ...
    @staticmethod
    def from_bytes(data: bytes) -> "DelegationChain":
        """Parse a serialized chain. Raises ``TokenError`` on an empty
        chain, too many links, or trailing garbage."""
        ...
    def to_bytes(self) -> bytes:
        """Serialize to wire bytes (a ``TokenChain`` blob)."""
        ...
    def subjects(self) -> List[bytes]:
        """The subject entity-id of each link, root-to-leaf."""
        ...
    @property
    def leaf(self) -> bytes:
        """The terminal (leaf) subject entity-id — the agent this chain
        attributes to."""
        ...
    @property
    def root(self) -> bytes:
        """The root issuer entity-id the chain anchors at."""
        ...
    def __len__(self) -> int: ...

# -----------------------------------------------------------------------------
# Device enrollment (HERMES_INTEGRATION_PLAN_V2.md Phase 1).
# -----------------------------------------------------------------------------

def fingerprint(entity: bytes) -> str:
    """A short, human-comparable fingerprint of a 32-byte entity-id, shown
    on both sides of a join (``A1B2-C3D4-E5F6-0789``)."""
    ...

class InviteToken:
    """A pre-authorization to *ask* to join a mesh — not a key. Carries the
    mesh ``root``, a ``rendezvous`` locator, a single-use nonce, and a short
    TTL. The copy-paste / QR form is :meth:`encode`."""

    @staticmethod
    def decode(s: str) -> "InviteToken":
        """Parse a ``net-invite:<base64url>`` string. Raises on a missing
        prefix, bad base64, or malformed bytes."""
        ...
    def encode(self) -> str:
        """The copy-paste / QR invite string."""
        ...
    def root_fingerprint(self) -> str:
        """The displayed fingerprint of the mesh root — show it to the joiner."""
        ...
    def is_expired(self, now: int) -> bool:
        """Whether the invite has expired at ``now`` (unix secs)."""
        ...
    def to_bytes(self) -> bytes: ...
    @staticmethod
    def from_bytes(data: bytes) -> "InviteToken": ...
    @property
    def root(self) -> bytes:
        """The mesh root entity-id this invite admits into."""
        ...
    @property
    def rendezvous(self) -> str:
        """The transport locator the device dials."""
        ...
    @property
    def expires_at(self) -> int: ...

class JoinRequest:
    """A device's request to join, signed by the device's own key."""

    @staticmethod
    def create(
        device: Identity, name: str, tags: List[str], invite: InviteToken
    ) -> "JoinRequest":
        """Build + sign a request against ``invite``. ``device`` is the opaque
        ``Identity`` handle whose key is enrolled (H8: seed stays in Rust)."""
        ...
    def verify_self_signature(self) -> bool:
        """``True`` if the device's self-signature verifies."""
        ...
    def to_bytes(self) -> bytes: ...
    @staticmethod
    def from_bytes(data: bytes) -> "JoinRequest":
        """Parse wire bytes (does not verify the signature)."""
        ...
    @property
    def device(self) -> bytes: ...
    @property
    def name(self) -> str: ...
    @property
    def tags(self) -> List[str]: ...

class JoinOutcome:
    """The operator's response to a join request — admitted (carrying the
    granted chain) or rejected (with a stable code + message)."""

    @staticmethod
    def from_bytes(data: bytes) -> "JoinOutcome": ...
    def to_bytes(self) -> bytes: ...
    def into_chain(self, device: bytes, invite_root: bytes) -> DelegationChain:
        """Device-side: verify the admitted grant anchors at ``invite_root``
        and binds to ``device``, returning the ``DelegationChain``. Raises on a
        rejection or an untrusted grant (wrong root / device)."""
        ...
    @property
    def is_admitted(self) -> bool: ...
    @property
    def reject_code(self) -> Optional[int]:
        """The stable reject code (1..=7: malformed, unknown-invite, expired,
        bad-request, replay, internal, denied) if rejected, else ``None``."""
        ...
    @property
    def reject_message(self) -> Optional[str]: ...

class DeviceRecord:
    """One enrolled device in the operator's inventory."""

    @property
    def device(self) -> bytes: ...
    @property
    def name(self) -> str: ...
    @property
    def tags(self) -> List[str]: ...
    @property
    def enrolled_at(self) -> int: ...
    @property
    def revoked_at(self) -> Optional[int]:
        """Unix-seconds the device was revoked, or ``None`` while active."""
        ...
    @property
    def is_revoked(self) -> bool: ...

class DeviceEnrollment:
    """A device's persisted enrollment — its own key + the ``root -> device``
    grant it received — so it survives restarts without re-pairing. The device
    seed stays in Rust (H8); :attr:`device` hands back an opaque ``Identity``."""

    def __init__(
        self,
        device: Identity,
        chain: DelegationChain,
        rendezvous: str,
        enrolled_at: int,
    ) -> None: ...
    @staticmethod
    def load(path: str) -> Optional["DeviceEnrollment"]:
        """Load a persisted enrollment. ``None`` if none is saved yet; raises on
        a corrupt file."""
        ...
    def save(self, path: str) -> None:
        """Persist to ``path`` (0600, atomic). Overwrites — e.g. after renewal."""
        ...
    def is_valid(self, revocation: RevocationRegistry, skew_seconds: int = 0) -> bool:
        """Whether the grant still verifies + is unexpired. An empty registry is
        fine device-side (the provider enforces revocation on invoke)."""
        ...
    def needs_renewal(self, window_seconds: int, now: int) -> bool:
        """Whether the grant is within ``window_seconds`` of expiry at ``now``."""
        ...
    @property
    def device(self) -> Identity:
        """The device's opaque ``Identity`` handle — extend the grant to a
        gateway with it."""
        ...
    @property
    def chain(self) -> DelegationChain: ...
    @property
    def rendezvous(self) -> str:
        """The operator's rendezvous locator — where the device dials to renew."""
        ...
    @property
    def root(self) -> bytes: ...
    @property
    def enrolled_at(self) -> int: ...
    @property
    def expires_at(self) -> int: ...

class OperatorEnrollment:
    """The operator side: mint invites, approve join requests into
    ``root -> device`` delegations, and manage the device inventory."""

    def __init__(
        self, root: Identity, registry_path: str, revocation_path: str
    ) -> None: ...
    @staticmethod
    def with_default_paths(root: Identity) -> "OperatorEnrollment":
        """Build using the per-user default store paths. Raises if neither
        resolves."""
        ...
    def invite(self, rendezvous: str, ttl_seconds: int) -> InviteToken:
        """Mint an invite valid for ``ttl_seconds``, tracking it so a later
        :meth:`approve` can match a request. ``rendezvous`` is the transport
        locator devices dial."""
        ...
    def approve(
        self, request: JoinRequest, grant_ttl_seconds: int, max_depth: Optional[int] = ...
    ) -> DelegationChain:
        """Approve a request (auto — invite-as-authorization): run the checks,
        record the device, retire the single-use invite, return the
        ``root -> device`` chain. Raises on any rejection."""
        ...
    def handle_join_request(
        self, request_bytes: bytes, grant_ttl_seconds: int, max_depth: Optional[int] = ...
    ) -> bytes:
        """Server-side: turn serialized ``JoinRequest`` bytes into serialized
        ``JoinOutcome`` bytes (auto — invite-as-authorization). Never raises; a
        rejection is a coded ``JoinOutcome``."""
        ...
    def revoke(self, device: bytes) -> None:
        """Revoke a device: raise its revocation floor and stamp the inventory."""
        ...
    def devices(self) -> List[DeviceRecord]:
        """The enrolled devices in the inventory."""
        ...
    def forget(self, device: bytes) -> bool:
        """Prune a device from the inventory (orthogonal to revoking its floor).
        Returns whether a record existed."""
        ...
    def pending_invites(self, now: int) -> List[InviteToken]:
        """Outstanding (minted, unredeemed, unexpired at ``now``) invites."""
        ...
    @property
    def root_id(self) -> bytes: ...
    def root_fingerprint(self) -> str: ...

class EnrollmentServeHandle:
    """A served enrollment service (returned by
    ``NetMesh.serve_enrollment_auto``). The mesh owns the service: it stays
    up until :meth:`stop` or the mesh's ``shutdown()``, even if this handle
    is dropped."""

    def stop(self) -> None:
        """Stop serving enrollment (unregister the service)."""
        ...
    @property
    def serving(self) -> bool: ...

class LocalPublicationHandle:
    """A live publication of a node's OWN local tools (returned by
    ``NetMesh.publish_tools``). Hold it to keep the tools announced + served."""

    @property
    def tools(self) -> List[str]:
        """The served tool ids (channel-safe)."""
        ...
    @property
    def skipped_tools(self) -> List[str]:
        """Tool names skipped because they had no usable id (an empty name)."""
        ...
    @property
    def serving(self) -> bool:
        """Whether the publication is still live."""
        ...
    def withdraw(self) -> None:
        """Withdraw immediately: re-announce the remaining set so peers stop
        advertising these tools, then stop the services. Idempotent."""
        ...
    def stop(self) -> None:
        """Stop serving (unregister on drop; does not re-announce). Idempotent."""
        ...

class A2aServeHandle:
    """The served agent-to-agent task services (returned by
    ``NetMesh.serve_a2a`` or ``PaymentProvider.serve_a2a_configured``). The
    mesh owns them: they stay up until :meth:`stop` or the mesh's
    ``shutdown()``, even if this handle is dropped."""

    def stop(self) -> None:
        """Stop accepting A2A tasks (unregister the services)."""
        ...
    @property
    def serving(self) -> bool: ...
    @property
    def services(self) -> int:
        """How many nRPC services are registered: three on the free
        ``NetMesh.serve_a2a`` path, five on the configured
        ``PaymentProvider.serve_a2a_configured`` one (which also serves
        ``net.a2a.prepare`` and ``net.a2a.describe``). ``0`` once stopped."""
        ...

class PaymentRefused(Exception):
    """A paid A2A submission was refused on payment or admission grounds — the
    provider answered the ``net.payment`` application error rather than an ack.

    ``args`` is ``(message, schematic_json | None)``: the human refusal, and
    the machine-actionable ``net.payment.failure@1`` document when the provider
    sent one (also on :attr:`schematic`). The schematic's ``reason`` names the
    refusal (``missing_quote``, ``binding_required``, ``binding_rejected``,
    ``no_reservation``, ``admission_revoked``, ``journal_unavailable``,
    ``input_binding_mismatch``) and its ``recovery`` block says whether
    retrying or re-quoting is safe. Distinct from a transport failure
    (``RuntimeError``) for exactly that reason."""

    schematic: Optional[str]

class JournalOwnedElsewhere(Exception):
    """The A2A admission journal at this path is already owned by a live holder
    — another :class:`PaymentProvider` in this process, or another process on
    this machine. Two writers over one set of admission records would each
    believe they may launch the same paid work, so
    :meth:`PaymentProvider.serve_a2a_configured` fails closed instead.
    Ownership is held for the lifetime of the serve handle."""

# =============================================================================
# Stubs for symbols exported by `net._net` at runtime that aren't yet typed
# in detail here. Each class is declared without full method signatures so
# `from net import X` resolves cleanly under mypy / pyright; method-level
# typing happens at runtime via inspect / help(X). For the authoritative
# method surface, see the matching PyO3 source under
# `net/crates/net/bindings/python/src/<file>.rs`.
# =============================================================================

# ---- MeshOS daemon-author SDK (`meshos.rs`) ---------------------------------

class MeshOsSdkError(Exception):
    """MeshOS SDK-level error. Carries a ``.kind`` attribute matching
    the ``<<meshos-sdk-kind:KIND>>`` envelope; see
    ``net_sdk.meshos.meshos_sdk_error_kind``."""

    kind: Optional[str]

class MeshOsDaemonSdk:
    """Entry point for daemon-author code. Construct via
    :py:meth:`start`; use ``register_daemon`` to register a
    Python daemon instance. See
    `net/crates/net/bindings/python/src/meshos.rs` for the
    full method surface."""

    @staticmethod
    def start(
        config: Optional[dict] = None,
        control_capacity: Optional[int] = None,
    ) -> "MeshOsDaemonSdk":
        """Start the SDK with optional config + the substrate's
        ``LoggingDispatcher`` as the action consumer."""
        ...
    def register_daemon(
        self, daemon: Any, identity: "Identity"
    ) -> "MeshOsDaemonHandle":
        """Register a Python daemon under the supplied identity."""
        ...
    def dropped_control_events(self) -> int:
        """Diagnostic counter — total control events the router
        dropped because a daemon's channel was full."""
        ...
    def shutdown(self) -> None:
        """Tear down the wrapped runtime. Consumes the SDK by
        value — subsequent calls raise ``already_shutdown``."""
        ...
    def __enter__(self) -> "MeshOsDaemonSdk": ...
    def __exit__(
        self,
        exc_type: Optional[Any] = None,
        exc_value: Optional[Any] = None,
        exc_traceback: Optional[Any] = None,
    ) -> bool: ...
    def __repr__(self) -> str: ...

class MeshOsDaemonHandle:
    """Operator-side handle to a registered daemon. See `meshos.rs`."""

    @property
    def daemon_id(self) -> int:
        """Substrate identifier (the keypair's origin hash).
        Stable across the handle's lifetime, including after
        shutdown."""
        ...
    @property
    def daemon_name(self) -> str:
        """Daemon's ``name`` at registration. Stable across the
        handle's lifetime, including after shutdown."""
        ...
    def metadata(self) -> dict:
        """Return the cached metadata view as a dict."""
        ...
    def refresh_metadata(self) -> dict:
        """Rebuild the metadata view from the runtime's latest
        snapshot."""
        ...
    def next_control(self, timeout_ms: Optional[int] = None) -> Optional[dict]:
        """Block until the next control event arrives, or
        ``timeout_ms`` elapses, or the runtime shuts down."""
        ...
    def try_next_control(self) -> Optional[dict]:
        """Non-blocking control-event receive. Returns ``None``
        if the channel is empty / closed."""
        ...
    def control_closed(self) -> bool:
        """Whether no control event can ever arrive again: the runtime
        shut down (or the handle was consumed) and the channel is
        drained. Tells a "never" ``None`` from a "not yet" one."""
        ...
    def publish_log(self, level: str, message: str) -> None:
        """Publish a log line tagged with this daemon's id.
        ``level`` is one of ``trace|debug|info|warn|error``."""
        ...
    def publish_capabilities(self, caps: Optional[dict] = None) -> None:
        """Publish (or update) the daemon's capability set."""
        ...
    def graceful_shutdown(self, grace_ms: Optional[int] = None) -> None:
        """Drive a graceful shutdown. Sends ``Shutdown
        { grace_period_ms }`` on the daemon's control channel,
        parks for ``grace_ms``, then unregisters. Consumes the
        handle."""
        ...
    def signal_shutdown(self, grace_ms: Optional[int] = None) -> None:
        """Send ``Shutdown { grace_period_ms }`` and return at once,
        WITHOUT consuming the handle, so a parked ``next_control``
        receives it. Wait on ``registered``, then ``close()``."""
        ...
    @property
    def registered(self) -> bool:
        """Whether the daemon is still registered."""
        ...
    def close(self) -> None:
        """Unregister and consume the handle now. Idempotent."""
        ...
    def __enter__(self) -> "MeshOsDaemonHandle": ...
    def __exit__(
        self,
        exc_type: Optional[Any] = None,
        exc_value: Optional[Any] = None,
        exc_traceback: Optional[Any] = None,
    ) -> bool: ...
    def __repr__(self) -> str: ...

# ---- MeshDB query layer (`meshdb.rs`) ---------------------------------------

class MeshDbError(Exception):
    """MeshDB query-layer error. Carries a ``<<meshdb-kind:...>>``
    envelope; see ``net_sdk.meshdb``."""

    kind: Optional[str]

class ResultRow:
    """One row from a query result. ``origin`` is the chain's
    16-hex u64 identifier; ``seq`` is the sequence number;
    ``payload`` is opaque bytes."""

    @property
    def origin(self) -> int: ...
    @property
    def seq(self) -> int: ...
    @property
    def payload(self) -> bytes: ...
    def decode_aggregate(self) -> Optional["AggregateResult"]:
        """Try to decode this row's payload as an aggregate
        payload. Returns ``None`` for non-aggregate rows."""
        ...
    def decode_joined(self) -> Optional["JoinedRow"]:
        """Try to decode this row's payload as a joined-row
        payload. Returns ``None`` when the bytes don't
        deserialize as a JoinedRow."""
        ...
    def decode_window(self) -> Optional["WindowBoundary"]:
        """Try to decode this row's payload as a window bucket.
        Returns ``None`` when the bytes don't deserialize as a
        WindowBoundary."""
        ...
    def __repr__(self) -> str: ...

class AggregateResult:
    """Decoded aggregate-row payload. ``kind`` names which
    aggregate function ran; ``value`` is the numeric output;
    ``count`` mirrors ``value`` as an integer for count-flavored
    kinds."""

    @property
    def group(self) -> Optional["GroupKey"]: ...
    @property
    def kind(self) -> str: ...
    @property
    def value(self) -> Optional[float]: ...
    @property
    def count(self) -> Optional[int]: ...
    def __repr__(self) -> str: ...

class GroupKey:
    """Decoded group-key identifier carried inside an
    ``AggregateResult``. ``kind`` is ``"origin"`` / ``"seq"`` /
    ``"origin_seq"``."""

    @property
    def kind(self) -> str: ...
    @property
    def origin(self) -> Optional[int]: ...
    @property
    def seq(self) -> Optional[int]: ...
    def __repr__(self) -> str: ...

class JoinedRow:
    """Decoded join-row payload. ``left`` / ``right`` are the
    source rows from each side of the join; either side is
    ``None`` for outer-join unmatched rows."""

    @property
    def left(self) -> Optional["ResultRow"]: ...
    @property
    def right(self) -> Optional["ResultRow"]: ...
    def __repr__(self) -> str: ...

class WindowBoundary:
    """Decoded window-bucket payload. ``start`` and ``end`` are
    the bucket's seq bounds (half-open); ``rows`` is the list of
    rows that landed in the bucket."""

    @property
    def start(self) -> int: ...
    @property
    def end(self) -> int: ...
    @property
    def rows(self) -> List["ResultRow"]: ...
    def __repr__(self) -> str: ...

class CachePolicy:
    """Cache config envelope for ``ExecuteOptions``."""

    @staticmethod
    def permanent() -> "CachePolicy":
        """Cache until LRU eviction. Use only for queries whose
        result is immutable under substrate semantics."""
        ...
    @staticmethod
    def time_bound(seconds: float = 5.0) -> "CachePolicy":
        """TTL expiry. Defaults to 5 s; a negative or non-finite value falls
        back to 5 s. Raises ``ValueError`` for a value too large for a
        duration."""
        ...
    def __repr__(self) -> str: ...

class ExecuteOptions:
    """Per-execute options. Defaults: ``bypass_cache=False``,
    ``cache_policy=TimeBound(5s)``."""

    def __init__(
        self,
        bypass_cache: bool = False,
        cache_policy: Optional["CachePolicy"] = None,
    ) -> None: ...
    @property
    def bypass_cache(self) -> bool: ...
    def __repr__(self) -> str: ...

class Predicate:
    """MeshDB filter predicate IR (note: distinct from the
    capability-system ``Predicate``). Construct via the static
    factory methods."""

    @staticmethod
    def exists(field: str) -> "Predicate":
        """``field`` is present (any value)."""
        ...
    @staticmethod
    def equals(field: str, value: str) -> "Predicate":
        """``field == value`` (string equality)."""
        ...
    @staticmethod
    def numeric_at_least(field: str, threshold: float) -> "Predicate":
        """``field >= threshold`` (numeric)."""
        ...
    @staticmethod
    def numeric_at_most(field: str, threshold: float) -> "Predicate":
        """``field <= threshold`` (numeric)."""
        ...
    @staticmethod
    def numeric_in_range(field: str, min: float, max: float) -> "Predicate":
        """``min <= field <= max`` (numeric, both bounds inclusive)."""
        ...
    @staticmethod
    def string_prefix(field: str, prefix: str) -> "Predicate":
        """``field.startswith(prefix)``."""
        ...
    @staticmethod
    def string_matches(field: str, pattern: str) -> "Predicate":
        """``pattern in field`` (substring)."""
        ...
    @staticmethod
    def semver_at_least(field: str, version: str) -> "Predicate":
        """``field >= version`` (semver)."""
        ...
    @staticmethod
    def and_(predicates: List["Predicate"]) -> "Predicate":
        """Conjunction. Empty list evaluates to ``True``."""
        ...
    @staticmethod
    def or_(predicates: List["Predicate"]) -> "Predicate":
        """Disjunction. Empty list evaluates to ``False``."""
        ...
    @staticmethod
    def not_(predicate: "Predicate") -> "Predicate":
        """Negation."""
        ...
    def __repr__(self) -> str: ...

class MeshQuery:
    """A planned query AST. Reusable across runners. Construct
    via static factory methods or via ``MeshQuery.builder()``."""

    @staticmethod
    def at(origin: int, seq: int) -> "MeshQuery":
        """Read the event at ``seq`` from chain ``origin``."""
        ...
    @staticmethod
    def between(origin: int, start: int, end: int) -> "MeshQuery":
        """Read events in the half-open seq range
        ``[start, end)`` from chain ``origin``."""
        ...
    @staticmethod
    def latest(origin: int) -> "MeshQuery":
        """Read the tip event from chain ``origin``."""
        ...
    @staticmethod
    def builder() -> "QueryBuilder":
        """Start a fluent builder."""
        ...
    @staticmethod
    def filter(inner: "MeshQuery", predicate: "Predicate") -> "MeshQuery":
        """Filter ``inner``'s rows by ``predicate``."""
        ...
    @staticmethod
    def window(inner: "MeshQuery", size: int) -> "MeshQuery":
        """Tumbling window on ``seq`` with the given bucket
        ``size``."""
        ...
    @staticmethod
    def count(
        inner: "MeshQuery", group_by: Optional[List[str]] = None
    ) -> "MeshQuery":
        """Count rows."""
        ...
    @staticmethod
    def sum(
        inner: "MeshQuery",
        field: str,
        group_by: Optional[List[str]] = None,
    ) -> "MeshQuery":
        """Sum of a numeric field across rows."""
        ...
    @staticmethod
    def avg(
        inner: "MeshQuery",
        field: str,
        group_by: Optional[List[str]] = None,
    ) -> "MeshQuery":
        """Arithmetic mean across rows whose field resolves to
        a number."""
        ...
    @staticmethod
    def min(
        inner: "MeshQuery",
        field: str,
        group_by: Optional[List[str]] = None,
    ) -> "MeshQuery": ...
    @staticmethod
    def max(
        inner: "MeshQuery",
        field: str,
        group_by: Optional[List[str]] = None,
    ) -> "MeshQuery": ...
    @staticmethod
    def percentile(
        inner: "MeshQuery",
        field: str,
        p: float,
        group_by: Optional[List[str]] = None,
    ) -> "MeshQuery":
        """Nearest-rank exact percentile at ``p`` in
        ``[0.0, 1.0]``."""
        ...
    @staticmethod
    def distinct_count(
        inner: "MeshQuery",
        field: str,
        group_by: Optional[List[str]] = None,
    ) -> "MeshQuery":
        """Exact distinct count over the canonical string
        projection of a field."""
        ...
    @staticmethod
    def lineage_emit(
        origin: int, entries: List["LineageEntry"], direction: str
    ) -> "MeshQuery":
        """Emit a pre-walked lineage as one ``ResultRow`` per
        entry. ``direction`` is ``"back"`` or ``"forward"``."""
        ...
    @staticmethod
    def join(
        left: "MeshQuery",
        right: "MeshQuery",
        kind: str,
        key: str,
        strategy: Optional[str] = None,
        watermark_secs: float = 5.0,
    ) -> "MeshQuery":
        """Inner / outer hash-join over row-intrinsic or JSON
        payload keys."""
        ...
    def __repr__(self) -> str: ...

class QueryBuilder:
    """Fluent builder for the common-ops query shape. Chain
    ``.at`` / ``.between`` / ``.latest`` to seed; ``.filter`` /
    ``.count`` / aggregates / ``.window`` / ``.join`` to
    compose; ``.build()`` to consume into a ``MeshQuery``."""

    def at(self, origin: int, seq: int) -> "QueryBuilder":
        """Source: read a single event at ``seq``."""
        ...
    def between(
        self, origin: int, start: int, end: int
    ) -> "QueryBuilder":
        """Source: read events in the half-open seq range."""
        ...
    def latest(self, origin: int) -> "QueryBuilder":
        """Source: read the tip event."""
        ...
    def filter(self, predicate: "Predicate") -> "QueryBuilder":
        """Filter the current pipeline's rows by ``predicate``."""
        ...
    def count(
        self, group_by: Optional[List[str]] = None
    ) -> "QueryBuilder": ...
    def sum(
        self, field: str, group_by: Optional[List[str]] = None
    ) -> "QueryBuilder": ...
    def avg(
        self, field: str, group_by: Optional[List[str]] = None
    ) -> "QueryBuilder": ...
    def min(
        self, field: str, group_by: Optional[List[str]] = None
    ) -> "QueryBuilder": ...
    def max(
        self, field: str, group_by: Optional[List[str]] = None
    ) -> "QueryBuilder": ...
    def percentile(
        self,
        field: str,
        p: float,
        group_by: Optional[List[str]] = None,
    ) -> "QueryBuilder": ...
    def distinct_count(
        self, field: str, group_by: Optional[List[str]] = None
    ) -> "QueryBuilder": ...
    def window(self, size: int) -> "QueryBuilder":
        """Tumbling window on ``seq`` over the current pipeline."""
        ...
    def join(
        self,
        right: "MeshQuery",
        kind: str,
        key: str,
        strategy: Optional[str] = None,
        watermark_secs: float = 5.0,
    ) -> "QueryBuilder": ...
    def build(self) -> "MeshQuery":
        """Terminal: consume the builder into a ``MeshQuery``."""
        ...
    def __repr__(self) -> str: ...

class LineageEntry:
    """One chain reached during a lineage walk. Hand to
    ``MeshQuery.lineage_emit(...)``."""

    def __init__(
        self, origin: int, depth: int, tip_seq: Optional[int] = None
    ) -> None: ...
    @property
    def origin(self) -> int: ...
    @property
    def depth(self) -> int: ...
    @property
    def tip_seq(self) -> Optional[int]: ...
    def __repr__(self) -> str: ...

class InMemoryChainReader:
    """In-process ``ChainReader`` Python wrapper. Slice 1 ships
    a simple in-memory variant; ``.append(origin, seq, payload)``
    populates it. Pass to ``MeshQueryRunner``."""

    def __init__(self) -> None: ...
    def append(self, origin: int, seq: int, payload: bytes) -> None:
        """Append a single event to the in-memory store."""
        ...
    def latest_seq(self, origin: int) -> Optional[int]:
        """Tip of chain ``origin``, or ``None`` if unknown."""
        ...
    def __repr__(self) -> str: ...

class MeshQueryRunner:
    """Drives query execution against an ``InMemoryChainReader``.
    Sync-drain by design — Python is sync-first."""

    def __init__(
        self, reader: "InMemoryChainReader", enable_cache: bool = False
    ) -> None: ...
    def execute(
        self,
        query: "MeshQuery",
        options: Optional["ExecuteOptions"] = None,
    ) -> List["ResultRow"]:
        """Execute ``query`` synchronously. Returns the full row
        list."""
        ...

# ---- Dataforts blob surface (`blob.rs`) -------------------------------------

class BlobError(Exception):
    """Dataforts blob-layer error."""

class BlobRef:
    """Content-addressed pointer to a blob payload (substrate-resolved).

    ``blob_publish`` returns the *encoded* form; parse it with
    :meth:`from_encoded` to read the hash or URI.
    """

    @property
    def version(self) -> int: ...
    @property
    def uri(self) -> str: ...
    @property
    def hash(self) -> Optional[bytes]:
        """32-byte BLAKE3 content hash of a ``Small`` ref; ``None`` for a
        chunked (manifest / tree) ref."""
        ...
    @property
    def size(self) -> int: ...
    @property
    def is_tree(self) -> bool: ...
    @property
    def is_chunked(self) -> bool: ...
    def encode(self) -> bytes:
        """The wire form that rides inside an event payload."""
        ...
    @staticmethod
    def from_encoded(data: bytes) -> Optional["BlobRef"]:
        """Parse an encoded ref. ``None`` when ``data`` is not one."""
        ...

class MeshBlobAdapter:
    """Substrate-owned blob adapter; publish / resolve through the mesh."""

    def __init__(
        self,
        redex: "Redex",
        adapter_id: str,
        *,
        persistent: bool = False,
        overflow: Optional[object] = None,
        tree_node_cache_bytes: Optional[int] = None,
    ) -> None: ...
    @property
    def adapter_id(self) -> str: ...
    def store(self, blob_ref: "BlobRef", data: bytes) -> None:
        """Store ``data`` under ``blob_ref`` (BLAKE3-verified)."""
        ...
    def fetch(self, blob_ref: "BlobRef") -> bytes:
        """Read the bytes back."""
        ...
    def exists(self, blob_ref: "BlobRef") -> bool: ...

def register_blob_adapter(adapter_id: str, adapter: object) -> None: ...
def register_filesystem_blob_adapter(adapter_id: str, root: str) -> None: ...
def unregister_blob_adapter(adapter_id: str) -> None: ...
def blob_adapter_ids() -> List[str]: ...
def blob_adapter_registered(adapter_id: str) -> bool: ...
def blob_publish(adapter_id: str, uri: str, data: bytes) -> bytes:
    """Store ``data`` under ``uri`` and return the encoded address."""
    ...
def blob_resolve(adapter_id: str, payload: bytes) -> bytes:
    """Resolve an encoded address back to its bytes."""
    ...

# ---- Blob + directory transfer (`transport.rs`) -----------------------------
#
# Node-driven transfer over the fairscheduler stream transport. Present iff
# the module was built with the ``dataforts`` feature.

class TransferError(Exception):
    """Raised on transfer operations: content not found, holder-discovery
    failure, hash mismatch, engine-not-installed, manifest decode, unsafe
    path, or transport failures."""

class TransferControl:
    """Transfer control frame (requester -> holder): "send me the chunk
    addressed by ``hash``".

    ``encode()`` emits the postcard wire form, byte-identical across every
    language tier.
    """

    @staticmethod
    def request(hash: bytes) -> "TransferControl":
        """Build a ``Request`` for the 32-byte BLAKE3 content ``hash``.
        Raises ``ValueError`` unless ``hash`` is exactly 32 bytes."""
        ...
    @property
    def hash(self) -> bytes:
        """The 32-byte content hash this control requests."""
        ...
    def encode(self) -> bytes: ...
    @staticmethod
    def decode(bytes: bytes) -> "TransferControl":
        """Decode postcard wire bytes. Raises ``ValueError`` on a frame this
        build cannot parse."""
        ...
    def __repr__(self) -> str: ...

class TransferHeader:
    """Transfer header (holder -> requester): the first data-plane frame,
    declaring the total length (``Found``) or that the holder lacks the
    chunk (``NotFound``)."""

    @staticmethod
    def found(total_len: int) -> "TransferHeader":
        """``Found`` — ``total_len`` bytes of chunk data follow."""
        ...
    @staticmethod
    def not_found() -> "TransferHeader":
        """``NotFound`` — the holder does not have the chunk."""
        ...
    @property
    def is_found(self) -> bool: ...
    @property
    def total_len(self) -> Optional[int]:
        """The declared total length for a ``Found`` header, else ``None``."""
        ...
    def encode(self) -> bytes: ...
    @staticmethod
    def decode(bytes: bytes) -> "TransferHeader":
        """Decode postcard wire bytes. Raises ``ValueError`` on a frame this
        build cannot parse."""
        ...
    def __repr__(self) -> str: ...

def transfer_stream_id(nonce: int) -> int:
    """Construct a transfer stream id from a per-transfer ``nonce``."""
    ...
def is_transfer_stream_id(stream_id: int) -> bool:
    """True iff ``stream_id`` is a blob-transfer stream id."""
    ...
def next_transfer_stream_id() -> int:
    """Allocate a fresh, process-unique transfer stream id."""
    ...
def serve_blob_transfer(mesh: NetMesh, adapter: MeshBlobAdapter) -> None:
    """Install the blob-transfer engine on ``mesh`` over ``adapter``.
    Required before the node can serve chunks OR fetch them. Idempotent."""
    ...
def fetch_blob(mesh: NetMesh, holder_id: int, blob_ref: BlobRef) -> bytes:
    """Fetch a whole blob from the known holder ``holder_id``, returning the
    reassembled, BLAKE3-verified bytes. Tree refs are not supported by the
    transport bindings and raise ``TransferError``."""
    ...
def fetch_blob_discovered(mesh: NetMesh, blob_ref: BlobRef) -> bytes:
    """Like :func:`fetch_blob`, but discovers the holder among connected
    peers. When no peer serves the content the ``TransferError`` message is
    tagged ``all peers failed``, distinguishing it from a named-holder
    miss."""
    ...
def store_dir(mesh: NetMesh, adapter: MeshBlobAdapter, root: str) -> BlobRef:
    """Store the local directory at ``root`` as content-addressed blobs in
    ``adapter``, returning the directory-manifest ref a receiver hands to
    :func:`fetch_dir`."""
    ...
def fetch_dir(
    mesh: NetMesh, source_id: int, manifest_ref: BlobRef, dest: str
) -> Tuple[int, int]:
    """Fetch the directory whose manifest is ``manifest_ref`` from
    ``source_id`` and reconstruct it under ``dest``. Returns
    ``(files_written, bytes_written)``."""
    ...

# ---- Compute / daemon runtime (`compute.rs`) --------------------------------

class DaemonError(Exception):
    """Daemon-runtime error."""

class MigrationError(Exception):
    """Live-migration error. Carries a ``<<daemon: migration: KIND>>``
    envelope; see ``net.migration_error_kind``."""

class CausalEvent:
    """A causal event delivered to a daemon's ``process`` method."""

    origin_hash: int
    sequence: int
    payload: bytes

    def __init__(self, origin_hash: int, sequence: int, payload: bytes) -> None: ...

class DaemonRuntime:
    """Substrate-owned daemon supervisor. ``spawn`` / ``spawn_from_snapshot``
    / ``snapshot`` / ``shutdown``."""

    def __init__(self, mesh: NetMesh) -> None:
        """Build a compute runtime against an existing ``NetMesh``."""
        ...
    def set_migration_limits(
        self,
        *,
        max_snapshot_bytes: Optional[int] = None,
        max_inflight_bytes: Optional[int] = None,
        max_log_bytes: Optional[int] = None,
        chunk_dir: Optional[str] = None,
    ) -> None:
        """Let daemons with more than 64 MiB of state move to or from this
        node. Call it before ``start``, which announces the limits."""
        ...
    def start(self) -> None:
        """Transition to ``Ready`` and install the migration subprotocol
        handler. Idempotent; raises on a runtime that is shutting down."""
        ...
    def shutdown(self) -> None:
        """Drain daemons, clear factory registrations, uninstall the
        migration handler. The underlying ``NetMesh`` is untouched."""
        ...
    def is_ready(self) -> bool: ...
    def daemon_count(self) -> int: ...
    def register_factory(self, kind: str, factory: Callable[[], Any]) -> None:
        """Register a factory under ``kind``. It must return an object
        with a ``process(event)`` method and optional ``snapshot()`` /
        ``restore(state)``, and for a large state ``snapshot_chunk(offset)`` /
        ``restore_chunk(chunk, offset, total)``. Registering the same ``kind`` twice raises."""
        ...
    def spawn(
        self,
        kind: str,
        identity: Identity,
        config: Optional[Dict[str, Any]] = None,
    ) -> DaemonHandle:
        """Spawn a daemon of ``kind`` under ``identity``. ``config`` keys:
        ``auto_snapshot_interval`` (int), ``max_log_entries`` (int)."""
        ...
    def spawn_from_snapshot(
        self,
        kind: str,
        identity: Identity,
        snapshot_bytes: bytes,
        config: Optional[Dict[str, Any]] = None,
    ) -> DaemonHandle:
        """Like ``spawn``, seeding state via the daemon's ``restore``
        before any event lands."""
        ...
    def stop(self, origin_hash: int) -> None: ...
    def snapshot(self, origin_hash: int) -> Optional[bytes]: ...
    def deliver(self, origin_hash: int, event: CausalEvent) -> List[bytes]:
        """Deliver one event to the daemon; returns its output payloads."""
        ...
    def start_migration(
        self, origin_hash: int, source_node: int, target_node: int
    ) -> MigrationHandle: ...
    def start_migration_with(
        self,
        origin_hash: int,
        source_node: int,
        target_node: int,
        opts: Dict[str, Any],
    ) -> MigrationHandle:
        """``start_migration`` with options: ``transport_identity`` (bool),
        ``retry_not_ready_ms`` (int), ``progress_timeout_ms`` (int, greater
        than 0)."""
        ...
    def expect_migration(
        self,
        kind: str,
        origin_hash: int,
        config: Optional[Dict[str, Any]] = None,
    ) -> None: ...
    def register_migration_target_identity(
        self,
        kind: str,
        identity: Identity,
        config: Optional[Dict[str, Any]] = None,
    ) -> None: ...
    def frozen_daemons(self) -> List[Dict[str, Any]]:
        """The daemons that this node keeps frozen: handed over, and not known
        to be live on their target. Each is a dict with ``origin_hash``,
        ``other_node``, ``reason`` and ``age_ms``."""
        ...
    def bring_back(self, origin_hash: int) -> bool:
        """Have a frozen daemon go on here, because its target is gone for
        good. ``False`` if the target still answers and has to drop its copy
        first."""
        ...
    def migration_phase(self, origin_hash: int) -> Optional[str]:
        """``snapshot`` | ``transfer`` | ``restore`` | ``replay`` |
        ``cutover`` | ``complete``, or ``None`` when none is in flight."""
        ...

class DaemonHandle:
    """Handle to a spawned daemon."""

    @property
    def origin_hash(self) -> int: ...
    @property
    def entity_id(self) -> bytes: ...

class MigrationHandle:
    """Handle to an in-flight live-migration."""

    @property
    def origin_hash(self) -> int: ...
    @property
    def source_node(self) -> int: ...
    @property
    def target_node(self) -> int: ...
    def phase(self) -> Optional[str]:
        """Current phase, or ``None`` once the migration has left the
        orchestrator's records (terminal success or abort)."""
        ...
    def wait(self) -> None:
        """Block until terminal; raises ``MigrationError`` on abort."""
        ...
    def wait_with_timeout(self, timeout_ms: int) -> None: ...
    def cancel(self) -> None:
        """Best-effort cancel; past ``cutover`` this resolves without
        aborting."""
        ...
    def phases(self) -> Iterator[str]:
        """Yield each distinct phase until the migration is terminal."""
        ...

# ---- Groups (`groups.rs`) ---------------------------------------------------

class GroupError(Exception):
    """Group orchestration error."""

class ReplicaGroup:
    """N-replica HA group. Each member sees every event."""

    @staticmethod
    def spawn(
        runtime: DaemonRuntime,
        kind: str,
        replica_count: int,
        group_seed: bytes,
        lb_strategy: str,
        host_config: Optional[Dict[str, Any]] = None,
    ) -> ReplicaGroup:
        """Spawn a group bound to a started ``runtime``; ``kind`` must be
        registered via ``runtime.register_factory``."""
        ...
    def route_event(self, ctx: Optional[Dict[str, Any]] = None) -> int:
        """Pick the best-available replica; returns its ``origin_hash``
        for ``runtime.deliver``."""
        ...
    def scale_to(self, n: int) -> None: ...
    def on_node_failure(self, failed_node_id: int) -> List[int]:
        """Returns the indices of the replicas that were re-spawned."""
        ...
    def on_node_recovery(self, recovered_node_id: int) -> None: ...
    @property
    def health(self) -> Dict[str, Any]: ...
    @property
    def group_id(self) -> int: ...
    @property
    def replicas(self) -> List[Dict[str, Any]]: ...
    @property
    def replica_count(self) -> int: ...
    @property
    def healthy_count(self) -> int: ...

class ForkGroup:
    """Fork-style group with deterministic event partitioning."""

    @staticmethod
    def fork(
        runtime: DaemonRuntime,
        kind: str,
        parent_origin: int,
        fork_seq: int,
        fork_count: int,
        lb_strategy: str,
        host_config: Optional[Dict[str, Any]] = None,
    ) -> ForkGroup:
        """Fork ``fork_count`` new daemons from ``parent_origin`` at
        ``fork_seq``."""
        ...
    def route_event(self, ctx: Optional[Dict[str, Any]] = None) -> int: ...
    def scale_to(self, n: int) -> None: ...
    def on_node_failure(self, failed_node_id: int) -> List[int]: ...
    def on_node_recovery(self, recovered_node_id: int) -> None: ...
    @property
    def health(self) -> Dict[str, Any]: ...
    @property
    def parent_origin(self) -> int: ...
    @property
    def fork_seq(self) -> int: ...
    @property
    def fork_records(self) -> List[Dict[str, Any]]: ...
    def verify_lineage(self) -> bool: ...
    @property
    def members(self) -> List[Dict[str, Any]]: ...
    @property
    def fork_count(self) -> int: ...
    @property
    def healthy_count(self) -> int: ...

class StandbyGroup:
    """Active/standby group with leader election."""

    @staticmethod
    def spawn(
        runtime: DaemonRuntime,
        kind: str,
        member_count: int,
        group_seed: bytes,
        host_config: Optional[Dict[str, Any]] = None,
    ) -> StandbyGroup:
        """Member 0 starts active; the rest start as standbys with no
        snapshot (``synced_through == 0``)."""
        ...
    @property
    def active_origin(self) -> int: ...
    def sync_standbys(self) -> int: ...
    def promote(self) -> int: ...
    def on_node_failure(self, failed_node_id: int) -> Optional[int]: ...
    def on_node_recovery(self, recovered_node_id: int) -> None: ...
    @property
    def health(self) -> Dict[str, Any]: ...
    @property
    def active_healthy(self) -> bool: ...
    @property
    def active_index(self) -> int: ...
    def member_role(self, index: int) -> Optional[str]:
        """``"active"`` | ``"standby"`` | ``None`` (out-of-range index)."""
        ...
    def synced_through(self, index: int) -> Optional[int]: ...
    @property
    def buffered_event_count(self) -> int: ...
    @property
    def group_id(self) -> int: ...
    @property
    def members(self) -> List[Dict[str, Any]]: ...
    @property
    def member_count(self) -> int: ...
    @property
    def standby_count(self) -> int: ...

# ---- Deck operator SDK (`deck.rs`) ------------------------------------------

class DeckSdkError(Exception):
    """Deck operator SDK error. Carries a ``<<deck-sdk-kind:KIND>>``
    envelope; see ``net_sdk.deck.deck_sdk_error_kind``."""

    kind: Optional[str]

class OperatorIdentity:
    """Operator credential bundle. Construct via ``generate()``
    (tests) or ``from_seed(bytes)`` (production loads)."""

    @staticmethod
    def generate() -> "OperatorIdentity":
        """Generate a fresh operator identity."""
        ...
    @staticmethod
    def from_seed(seed: bytes) -> "OperatorIdentity":
        """Load from a 32-byte ed25519 seed."""
        ...
    @staticmethod
    def from_identity(identity: "Identity") -> "OperatorIdentity":
        """Build from an existing ``net.Identity``."""
        ...
    @property
    def operator_id(self) -> int:
        """64-bit operator identifier (the keypair's origin hash)."""
        ...
    def public_key(self) -> bytes:
        """32-byte ed25519 public key."""
        ...
    def sign_proposal(
        self, simulated: "SimulatedIceProposal"
    ) -> dict:
        """Sign a simulated ICE proposal. Returns
        ``{"operator_id": int, "signature": bytes}``."""
        ...
    def sign_payload(self, payload: bytes) -> dict:
        """Sign raw payload bytes with this operator's ed25519
        key."""
        ...
    def __repr__(self) -> str: ...

class DeckClient:
    """Operator-side client for the cluster's admin / snapshot /
    log / failure / ICE surfaces."""

    def __init__(
        self,
        operator_seed: bytes,
        meshos_config: Optional[dict] = None,
        deck_config: Optional[dict] = None,
    ) -> None:
        """Construct a deck client owning a private supervisor
        runtime. ``operator_seed`` must be exactly 32 bytes."""
        ...
    @staticmethod
    def from_meshos(
        sdk: "MeshOsDaemonSdk",
        identity: "OperatorIdentity",
        config: Optional[dict] = None,
    ) -> "DeckClient":
        """Construct against a running ``MeshOsDaemonSdk``."""
        ...
    def identity(self) -> "OperatorIdentity":
        """Operator identity bound to this client."""
        ...
    def close(self) -> None:
        """Tear down the private supervisor runtime if this
        client owns one. Idempotent."""
        ...
    @property
    def admin(self) -> "AdminCommands":
        """Typed admin-event surface."""
        ...
    def status(self) -> str:
        """One-shot read of the latest ``MeshOsSnapshot`` as a
        JSON string."""
        ...
    def status_summary(self) -> dict:
        """One-shot read of the rolled-up ``StatusSummary``."""
        ...
    def snapshots(self) -> "SnapshotStream":
        """Live snapshot stream — sync iterator over
        JSON-encoded ``MeshOsSnapshot`` strings."""
        ...
    def status_summary_stream(self) -> "StatusSummaryStream":
        """Live ``StatusSummary`` stream — sync iterator over
        typed dicts."""
        ...
    @property
    def ice(self) -> "IceCommands":
        """Break-glass surface."""
        ...
    def audit(self) -> Any:
        """Audit query builder over the in-memory admin-audit
        ring."""
        ...
    def subscribe_logs(self, filter: Optional[dict] = None) -> Any:
        """Subscribe to per-daemon / per-node log lines."""
        ...
    def subscribe_failures(self, since_seq: int = 0) -> Any:
        """Subscribe to executor failure records starting from
        ``since_seq + 1``."""
        ...
    def __repr__(self) -> str: ...

class AdminCommands:
    """Admin command dispatcher exposed via ``DeckClient.admin``.
    Each method commits an ``AdminEvent`` variant + returns a
    ``ChainCommit`` dict."""

    def drain(self, node: int, drain_for_ms: int) -> dict:
        """Drain a node — start draining workloads."""
        ...
    def enter_maintenance(
        self, node: int, drain_for_ms: Optional[int] = None
    ) -> dict:
        """Enter maintenance mode on a node."""
        ...
    def exit_maintenance(self, node: int) -> dict: ...
    def cordon(self, node: int) -> dict: ...
    def uncordon(self, node: int) -> dict: ...
    def drop_replicas(self, node: int, chains: List[int]) -> dict: ...
    def invalidate_placement(self, node: int) -> dict: ...
    def restart_all_daemons(self, node: int) -> dict: ...
    def clear_avoid_list(self, node: int) -> dict: ...

class SnapshotStream:
    """Live ``MeshOsSnapshot`` stream as a Python sync iterator.
    Each ``__next__`` blocks until the next snapshot publishes.
    Slice 1 returns JSON strings."""

    def __iter__(self) -> "SnapshotStream": ...
    def __next__(self) -> str: ...
    def close(self) -> None:
        """Close the stream explicitly. Subsequent ``__next__``
        calls raise ``StopIteration``. Idempotent."""
        ...

class StatusSummaryStream:
    """Live ``StatusSummary`` stream — sync iterator over typed
    dicts."""

    def __iter__(self) -> "StatusSummaryStream": ...
    def __next__(self) -> dict: ...
    def close(self) -> None: ...

class IceCommands:
    """ICE break-glass command dispatcher. Each factory returns
    an ``IceProposal`` that must be ``simulate()``-d before
    commit per the typestate contract."""

    def freeze_cluster(self, ttl_ms: int) -> "IceProposal": ...
    def flush_avoid_lists(self, scope: dict) -> "IceProposal": ...
    def force_evict_replica(
        self, chain: int, victim: int
    ) -> "IceProposal": ...
    def force_restart_daemon(
        self, id: int, name: str
    ) -> "IceProposal":
        """Propose force-restarting a daemon. ``id`` is the
        registry-local daemon id; ``name`` is
        ``MeshDaemon::name()``."""
        ...
    def force_cutover(
        self, chain: int, target: int
    ) -> "IceProposal": ...
    def kill_migration(self, migration: int) -> "IceProposal": ...
    def thaw_cluster(self) -> "IceProposal": ...

class IceProposal:
    """ICE break-glass proposal envelope. Pre-simulation
    typestate. Has no ``commit`` method — must be ``simulate()``-d
    first."""

    @property
    def issued_at_ms(self) -> int: ...
    def simulate(self) -> "SimulatedIceProposal":
        """Pre-execution preview. Consumes the proposal —
        subsequent calls raise
        ``DeckSdkError(kind="already_simulated")``."""
        ...
    def __repr__(self) -> str: ...

class SimulatedIceProposal:
    """Dry-run ICE proposal. Only class exposing ``commit``."""

    def blast_radius(self) -> str:
        """Pre-execution blast-radius preview as a JSON string."""
        ...
    @property
    def issued_at_ms(self) -> int: ...
    def blast_hash(self) -> bytes:
        """Blake3 digest of the blast radius. Signers must
        cover this exact hash."""
        ...
    def signing_payload(self) -> bytes:
        """Deterministic signing payload bytes the verifier will
        reconstruct."""
        ...
    def commit(self, signatures: List[dict]) -> dict:
        """Commit the proposal with the supplied operator
        signatures. Each signature is a dict
        ``{"operator_id": int, "signature": bytes}``."""
        ...
    def __repr__(self) -> str: ...

class OperatorRegistry:
    """Operator policy registry. Holds known operator public
    keys keyed by 64-bit operator id."""

    def __init__(self) -> None: ...
    def insert(self, operator_id: int, public_key: bytes) -> None:
        """Insert an operator's 32-byte ed25519 public key under
        ``operator_id``."""
        ...
    def register(self, identity: "OperatorIdentity") -> None:
        """Register ``identity``'s public key under its derived
        operator id."""
        ...
    def contains(self, operator_id: int) -> bool:
        """``True`` iff ``operator_id`` is registered."""
        ...
    def is_empty(self) -> bool: ...
    def verify(self, signature: dict, payload: bytes) -> None:
        """Verify a single ``OperatorSignature`` dict over
        ``payload``."""
        ...
    def verify_bundle(
        self,
        signatures: List[dict],
        payload: bytes,
        threshold: int,
    ) -> None:
        """Verify every signature in the bundle over ``payload``
        and confirm at least ``threshold`` distinct operator
        ids signed it."""
        ...
    def __contains__(self, operator_id: int) -> bool: ...
    def __len__(self) -> int: ...
    def __repr__(self) -> str: ...

class AdminVerifier:
    """Substrate-side admin commit verifier. Bundles an
    ``OperatorRegistry`` snapshot with the cluster's signature
    threshold + freshness / skew / ICE-cooldown windows."""

    def __init__(
        self, registry: "OperatorRegistry", threshold: int
    ) -> None: ...
    @staticmethod
    def with_freshness(
        registry: "OperatorRegistry",
        threshold: int,
        freshness_window_ms: int,
        future_skew_ms: int,
    ) -> "AdminVerifier":
        """Build with explicit freshness + future-skew windows
        and the default ICE cooldown."""
        ...
    @staticmethod
    def with_full_policy(
        registry: "OperatorRegistry",
        threshold: int,
        freshness_window_ms: int,
        future_skew_ms: int,
        ice_cooldown_ms: int,
    ) -> "AdminVerifier":
        """Build with every policy knob explicit."""
        ...
    @property
    def threshold(self) -> int: ...
    @property
    def freshness_window_ms(self) -> int: ...
    @property
    def future_skew_ms(self) -> int: ...
    @property
    def ice_cooldown_ms(self) -> int: ...
    def __repr__(self) -> str: ...

# ---- Redis Streams dedup (`redis_dedup.rs`) ---------------------------------

class RedisStreamDedup:
    """LRU-bounded dedup helper for Redis Streams consumers."""

# ---- Aggregator-registry RPC clients (`aggregator.rs`) ----------------------

class RegistryClientError(Exception):
    """Aggregator registry RPC failure.

    ``kind`` is one of ``"transport"`` | ``"codec"`` |
    ``"unknown-template"`` | ``"duplicate-group-name"`` |
    ``"spawn-rejected"`` | ``"spawn-not-supported"``.
    ``server_detail`` carries the long-form text.
    """
    kind: str
    server_detail: str | None

class UnknownTemplate(RegistryClientError): ...
class DuplicateGroupName(RegistryClientError): ...
class SpawnRejected(RegistryClientError): ...
class SpawnNotSupported(RegistryClientError): ...

class FoldQueryClientError(Exception):
    """Fold-query RPC failure.

    ``kind`` is one of ``"transport"`` | ``"codec"`` |
    ``"unknown-kind"`` | ``"unauthorized"`` (a daemon refused the caller:
    outside its summary visibility and not an operator), plus from the
    ``fold.query.v2`` calls ``"unknown-group"`` | ``"server-too-old"``.
    ``server_detail`` carries the long-form text.
    """
    kind: str
    server_detail: str | None

class UnknownFoldKind(FoldQueryClientError): ...
class FoldQueryServerTooOld(FoldQueryClientError):
    """The target answered NotFound for ``fold.query.v2``.

    Only a node without a channel registry answers that way, typically an
    aggregator daemon from before v2, which serves no v1 ``fold.query``
    either: this is not a cue to retry v1. A node with a registry that
    lacks v2 fails as ``"transport"`` instead.
    """

class RegistryClient:
    """Client for the ``aggregator.registry`` RPC service."""

    def __init__(self, mesh: NetMesh) -> None: ...
    def with_deadline(self, millis: int) -> RegistryClient: ...
    def list(self, target_node_id: int) -> List[Dict[str, Any]]: ...
    def spawn(
        self,
        target_node_id: int,
        template_name: str,
        group_name: str,
        replica_count: int,
    ) -> Dict[str, Any]: ...
    def unregister(self, target_node_id: int, group_name: str) -> bool: ...
    def __repr__(self) -> str: ...

class FoldQueryClient:
    """Client for the ``fold.query`` RPC service with a TTL cache."""

    def __init__(self, mesh: NetMesh) -> None: ...
    def with_ttl(self, millis: int) -> FoldQueryClient: ...
    def with_deadline(self, millis: int) -> FoldQueryClient: ...
    def query_latest(
        self, target_node_id: int, kind: int
    ) -> List[Dict[str, Any]]: ...
    def query_summarize_now(
        self, target_node_id: int, kind: int
    ) -> List[Dict[str, Any]]: ...
    def query_group_latest(
        self, target_node_id: int, kind: int, group: str | None = None
    ) -> List[Dict[str, Any]]: ...
    def query_group_summarize_now(
        self, target_node_id: int, kind: int, group: str | None = None
    ) -> List[Dict[str, Any]]: ...
    def invalidate_cache(self) -> None: ...
    def invalidate_target(self, target_node_id: int) -> None: ...
    def __repr__(self) -> str: ...

# =============================================================================
# nRPC — the synchronous surface (`mesh_rpc.rs`). Present iff the module was
# built with the `cortex` feature (the wheel default). The `Async*` siblings
# share the same MeshNode and live in the section below; `ServeHandle` is
# shared by both and is declared there.
# =============================================================================

class RpcError(Exception):
    """Base class for every nRPC failure. Catch it to handle any failure,
    or drill down to the concrete subclass. Messages carry the cross-binding
    ``nrpc:<kind>: `` prefix, so one regex matches Python, Node and Go."""

class RpcNoRouteError(RpcError):
    """The caller cannot reach the target — the node id is unknown to the
    local mesh, the reply-channel registry is at its cap, or a dispatcher
    hash collision precluded a fresh registration. NOT retried by the
    default retry policy."""

class RpcTimeoutError(RpcError):
    """The caller's deadline elapsed before the server responded. The
    caller side has already published CANCEL to the server."""

class RpcServerError(RpcError):
    """The server returned a non-Ok status. The message carries the status
    code and the server's diagnostic text."""

    handler_ran: bool
    """On an error a call raised: ``True`` when the handler already ran and
    only its reply was lost, so that calling again runs it again. NOT retried
    by the default retry policy. Absent on an error built any other way."""

class RpcTransportError(RpcError):
    """Underlying transport / publish failure (encryption, congestion, ...).
    Distinct from :class:`RpcNoRouteError`; the default retry policy DOES
    retry these because they are typically transient."""

class RpcCodecError(RpcError):
    """Local serialization failure — the typed wrapper could not encode the
    request or could not decode the response. A caller-fixable local bug;
    NOT retried by the default retry policy."""

class RpcAppError(RpcError):
    """Raise this inside a serve handler to return an application-defined
    status code: ``RpcAppError(code, body)`` becomes an Application status
    carrying ``body``, instead of collapsing into the generic Internal
    mapping."""

class RpcCancelledError(RpcError):
    """The unary call was cancelled mid-flight via :meth:`Cancellable.cancel`.
    CANCEL has been published to the server. NOT retried by the default
    retry policy."""

class RpcCapabilityDeniedError(RpcError):
    """The capability-auth gate denied the call: the target's signed
    announcement either omits the requested ``nrpc:<service>`` tag, or lists
    it with allow-lists the caller does not match. NOT retried — only a
    fresh, more permissive announcement from the target changes the
    verdict."""

class Cancellable:
    """Caller-side cancel token.

    Pass it as ``opts={'cancel': cancel}`` to any call; calling
    :meth:`cancel` from another thread aborts the call mid-flight — CANCEL
    fires on the wire and the caller observes :class:`RpcCancelledError`
    for a unary call or stream EOF for a streaming one. Cancelling before
    the call is issued latches the request, so the next call using this
    token short-circuits to cancelled.
    """

    def __init__(self) -> None: ...
    def cancel(self) -> None:
        """Request cancellation. Idempotent."""
        ...
    def is_cancelled(self) -> bool:
        """``True`` once :meth:`cancel` has been called."""
        ...

class RpcStream(Iterator[bytes]):
    """Iterator over a server-streaming call's response chunks.

    ``__next__`` blocks for the next chunk, raises ``StopIteration`` on
    clean EOF, and raises an :class:`RpcError` subclass on a terminal non-Ok
    status. Dropping the stream or calling :meth:`close` emits CANCEL.
    """

    def __iter__(self) -> "RpcStream": ...
    def __next__(self) -> bytes: ...
    def grant(self, n: int) -> None:
        """Grant ``n`` further flow-control credits to the server's pump.
        No-op unless the call set ``stream_window_initial``."""
        ...
    def flow_controlled(self) -> bool:
        """``True`` if the call set ``stream_window_initial``."""
        ...
    def close(self) -> None:
        """Close the stream, emitting CANCEL to the server. Idempotent."""
        ...

class ClientStreamCall:
    """Open client-streaming call. Push chunks with :meth:`send`, then
    :meth:`finish` to await the terminal response; :meth:`close` fires
    CANCEL if ``finish`` was never reached. Usable as a context manager."""

    def send(self, body: bytes) -> None: ...
    def finish(self) -> bytes:
        """Emit REQUEST_END and await the terminal response. Consumes the
        call."""
        ...
    def call_id(self) -> int: ...
    def flow_controlled(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> "ClientStreamCall": ...
    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool: ...

class DuplexSink:
    """Send half of a split duplex call."""

    def send(self, body: bytes) -> None: ...
    def finish(self) -> None:
        """Close the upload direction (emit REQUEST_END)."""
        ...
    def call_id(self) -> int: ...
    def flow_controlled(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> "DuplexSink": ...
    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool: ...

class DuplexStream(Iterator[bytes]):
    """Receive half of a split duplex call."""

    def __iter__(self) -> "DuplexStream": ...
    def __next__(self) -> bytes: ...
    def call_id(self) -> int: ...
    def close(self) -> None: ...

class DuplexCall(Iterator[bytes]):
    """Combined duplex call — iterate it for response chunks while pushing
    request chunks with :meth:`send`. :meth:`into_split` peels independent
    sink + stream halves, after which this handle is done and every further
    ``send`` / ``finish_sending`` / ``next()`` raises :class:`RpcError`."""

    def send(self, body: bytes) -> None: ...
    def finish_sending(self) -> None:
        """Close the upload direction (emit REQUEST_END). The response
        stream stays open."""
        ...
    def __iter__(self) -> "DuplexCall": ...
    def __next__(self) -> bytes: ...
    def into_split(self) -> Tuple[DuplexSink, DuplexStream]: ...
    def call_id(self) -> int: ...
    def flow_controlled(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> "DuplexCall": ...
    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool: ...

class RequestStreamRecv(Iterator[bytes]):
    """Server-side inbound request stream, handed to client-streaming and
    duplex handlers. Iterate it to drain the caller's chunks."""

    def __iter__(self) -> "RequestStreamRecv": ...
    def __next__(self) -> bytes: ...
    @property
    def caller_origin(self) -> int:
        """The caller's peer origin hash."""
        ...
    @property
    def call_id(self) -> int:
        """Substrate-minted call id, stable for the call's lifetime."""
        ...
    @property
    def deadline_ns(self) -> int:
        """The caller's declared deadline as absolute Unix-nanos; ``0``
        means no deadline. Handlers MAY observe it to short-circuit work
        that is already past the wire deadline."""
        ...
    @property
    def headers(self) -> List[Tuple[str, bytes]]:
        """Initial-REQUEST headers as ``(name, value)`` pairs; names are
        lowercase per the substrate convention."""
        ...

class ResponseSinkSend:
    """Outbound response sink, handed to server-streaming and duplex
    handlers."""

    def send(self, body: bytes) -> bool:
        """Emit one chunk without waiting; ``True`` if it was queued,
        ``False`` if it was dropped (the bounded queue feeding the response
        pump is full, or the call is gone). Use :meth:`send_wait` when every
        chunk must arrive."""
        ...

    def send_wait(self, body: bytes) -> bool:
        """Emit one chunk, waiting for queue room instead of dropping it;
        ``True`` once queued, ``False`` if the call is gone. Blocks the
        calling thread (GIL released) — for regular ``def`` handlers."""
        ...

    def asend_wait(self, body: bytes) -> Awaitable[bool]:
        """:meth:`send_wait` for ``async def`` handlers: an awaitable that
        resolves ``True`` once queued, ``False`` if the call is gone."""
        ...

class RpcCallEvent:
    """One observed RPC call boundary, handed to the callback installed via
    :meth:`MeshRpc.set_observer`. Every attribute is a plain int or str."""

    caller: int
    callee: int
    method: str
    latency_ms: int
    status_kind: str  # "ok" | "error" | "timeout" | "canceled"
    status_message: Optional[str]  # populated only when status_kind == "error"
    request_bytes: int
    response_bytes: int
    direction: str  # "outbound" | "inbound"; v1 emits only "outbound"
    ts_unix_ms: int

class ServiceMetrics:
    """Per-service caller- and server-side nRPC counters at a point in time.
    One element of :attr:`RpcMetricsSnapshot.services`."""

    service: str
    # ---- caller-side ----
    calls_total: int
    errors_no_route: int
    errors_timeout: int
    errors_server: int
    errors_transport: int
    in_flight: int
    latency_sum_ns: int
    latency_count: int
    latency_buckets: List[int]
    # ---- server-side ----
    handler_invocations_total: int
    handler_panics_total: int
    handler_in_flight: int
    handler_duration_sum_ns: int
    handler_duration_count: int
    handler_duration_buckets: List[int]
    streaming_chunks_emitted_total: int
    streaming_chunks_dropped_total: int
    capability_denied_total: int

class RpcMetricsSnapshot:
    """Snapshot of the per-service nRPC metrics registry."""

    # One entry per service called at least once since the mesh was
    # created, sorted by service name.
    services: List[ServiceMetrics]
    # Observer events dropped because the observer's bounded buffer was
    # full. A climbing value means the installed callback cannot keep up
    # with the dispatch rate — enqueue and drain off a dedicated thread.
    observer_dropped_total: int

class MeshRpc:
    """Synchronous nRPC client + server bound to an existing
    :class:`NetMesh`.

    Construction is cheap (an ``Arc`` clone of the mesh's node + runtime) —
    build one per mesh and reuse it. Every ``call*`` raises an
    :class:`RpcError` subclass on failure; every ``serve*`` returns a
    :class:`ServeHandle` whose ``close()`` unregisters the service while
    letting in-flight handlers finish.

    ``handler_timeout_ms`` caps the per-call wait for a Python handler and
    defaults to 60 000. A handler wedged past the cap surfaces to the caller
    as an Internal status so the in-flight slot is not leaked; ``0`` disables
    the cap, which lets a stuck handler hold a runtime worker forever.
    """

    def __init__(self, mesh: NetMesh) -> None: ...
    def serve(
        self,
        service: str,
        handler: Callable[[bytes], bytes],
        handler_timeout_ms: Optional[int] = None,
        *,
        check_requests: bool = False,
        check_replies: bool = False,
    ) -> "ServeHandle":
        """Register a unary handler callable as ``handler(req) -> bytes``.

        ``check_requests`` / ``check_replies`` check bodies against the
        description this node declared for ``service``
        (``describe_service``, which must come first): each request before
        the handler runs, each reply before it is sent."""
        ...
    def serve_streaming(
        self,
        service: str,
        handler: Callable[[bytes, ResponseSinkSend], Any],
        handler_timeout_ms: Optional[int] = None,
        *,
        check_requests: bool = False,
        check_replies: bool = False,
    ) -> "ServeHandle":
        """Register a server-streaming handler callable as
        ``handler(req, sink)``; emit chunks via ``sink.send(bytes)``. The
        substrate emits the terminal frame when the handler returns.

        ``check_requests`` / ``check_replies`` check the request and every
        item against the description this node declared for ``service``."""
        ...
    def serve_client_stream(
        self,
        service: str,
        handler: Callable[[RequestStreamRecv], bytes],
        handler_timeout_ms: Optional[int] = None,
    ) -> "ServeHandle":
        """Register a client-streaming handler callable as
        ``handler(stream) -> bytes``; iterate ``stream`` to drain the
        caller's chunks and return the terminal response."""
        ...
    def serve_duplex(
        self,
        service: str,
        handler: Callable[[RequestStreamRecv, ResponseSinkSend], Any],
        handler_timeout_ms: Optional[int] = None,
    ) -> "ServeHandle":
        """Register a duplex handler callable as ``handler(stream, sink)``."""
        ...
    def call(
        self,
        target_node_id: int,
        service: str,
        request: bytes,
        opts: Optional[Dict[str, Any]] = None,
    ) -> bytes:
        """Direct-addressed unary call — the capability index is NOT
        consulted. Pass ``opts={'cancel': Cancellable()}`` to let another
        thread abort the call mid-flight."""
        ...
    def call_service(
        self,
        service: str,
        request: bytes,
        opts: Optional[Dict[str, Any]] = None,
    ) -> bytes:
        """Service-discovery unary call: resolves ``service`` against the
        local capability index (``nrpc:<service>`` tags), applies the
        routing policy, then calls."""
        ...
    def call_service_sensed(
        self,
        service: str,
        request: bytes,
        readiness: "SensingSnapshot",
        opts: Optional[Dict[str, Any]] = None,
    ) -> bytes:
        """``call_service`` with the target chosen from an exact-provider
        readiness capture of ``nrpc:<service>`` (org feature). Nothing is
        pruned; the target is invoked once."""
        ...
    def call_streaming(
        self,
        target_node_id: int,
        service: str,
        request: bytes,
        opts: Optional[Dict[str, Any]] = None,
    ) -> RpcStream:
        """Open a direct-addressed server-streaming call."""
        ...
    def call_service_streaming(
        self,
        service: str,
        request: bytes,
        opts: Optional[Dict[str, Any]] = None,
    ) -> RpcStream:
        """Capability-routed streaming call — :meth:`call_service` routing
        with :meth:`call_streaming` result shape."""
        ...
    def call_service_streaming_sensed(
        self,
        service: str,
        request: bytes,
        readiness: "SensingSnapshot",
        opts: Optional[Dict[str, Any]] = None,
    ) -> RpcStream:
        """``call_service_streaming`` with the target chosen from an
        exact-provider readiness capture of ``nrpc:<service>`` (org feature).
        Nothing is pruned; the target is opened once."""
        ...
    def call_client_stream(
        self,
        target_node_id: int,
        service: str,
        opts: Optional[Dict[str, Any]] = None,
    ) -> ClientStreamCall:
        """Open a client-streaming call. The initial REQUEST is published
        lazily on the first ``send`` (or on ``finish`` for the zero-send
        path)."""
        ...
    def call_duplex(
        self,
        target_node_id: int,
        service: str,
        opts: Optional[Dict[str, Any]] = None,
    ) -> DuplexCall:
        """Open a duplex call. Pass ``opts={'request_window_initial': N}``
        / ``opts={'stream_window_initial': N}`` for per-direction flow
        control."""
        ...
    def find_service_nodes(self, service: str) -> List[int]:
        """Every node id currently advertising ``nrpc:<service>`` in the
        local capability index."""
        ...
    def describe_service(
        self,
        service: str,
        *,
        input_schema: Optional[str] = None,
        output_schema: Optional[str] = None,
        codec: Optional[str] = None,
        contract: Optional[str] = None,
    ) -> ServiceDescription:
        """Declare what ``service`` says about itself: its request and
        response schemas (JSON Schema, as text), its codec and a contract
        version. Announced with the service while it is served publicly.
        Raises ``RpcError`` when the description is malformed, over a
        limit, a duplicate, or would make this node's announcement
        unsendable."""
        ...
    def service_validator(self, node_id: int, service: str) -> "ServiceValidator":
        """A validator compiled from what ``node_id`` announced about its
        ``service``. Raises when it is not announced, or not whole yet."""
        ...
    def service_descriptor(
        self, node_id: int, service: str
    ) -> Optional[Dict[str, Any]]:
        """What ``node_id`` announces about its ``service``, or ``None``
        when it is not known to announce the service at all."""
        ...
    def service_descriptors(
        self, service: str
    ) -> List[Tuple[int, Dict[str, Any]]]:
        """What each provider of ``service`` announces about it, by node
        id. Providers that disagree are reported as they are."""
        ...
    def node_services(self, node_id: int) -> List[Tuple[str, Dict[str, Any]]]:
        """Every service ``node_id`` announces, by name, with what each
        declares."""
        ...
    def set_observer(
        self, observer: Optional[Callable[[RpcCallEvent], Any]] = None
    ) -> None:
        """Install (a callable) or clear (``None``) the caller-side nRPC
        observer, replacing any previous one. It fires once per completed
        outbound RPC off the runtime's blocking pool, and exceptions it
        raises are swallowed — an observer cannot influence the call. Keep
        it cheap: enqueue and drain elsewhere."""
        ...
    def metrics_snapshot(self) -> RpcMetricsSnapshot:
        """Snapshot the per-service nRPC metrics registry. Cheap enough to
        call on every scrape."""
        ...

# =============================================================================
# Async siblings — D-3.
#
# Each Async* class wraps the same Arc<...> as its sync counterpart.
# Methods marked ``async`` here return Python awaitables (the runtime
# uses ``pyo3-async-runtimes`` under the hood, so the same coroutine
# protocol applies). Stubs intentionally lean on the bare ``async def``
# form for IDE completion; the actual return values match the sync
# siblings' shapes.
# =============================================================================

from typing import AsyncIterator, Awaitable, Callable, Tuple, Union, overload

# ----- T1: net mesh + streams -----

class AsyncNetStream:
    """Async sibling of :class:`NetStream`. Same handle; awaitable sends."""

    @property
    def peer_node_id(self) -> int: ...
    @property
    def stream_id(self) -> int: ...
    def __repr__(self) -> str: ...
    async def send(self, events: List[bytes]) -> None: ...
    async def send_with_retry(
        self, events: List[bytes], max_retries: int = 8
    ) -> None: ...
    async def send_blocking(self, events: List[bytes]) -> None: ...

class AsyncNetMesh:
    """Async sibling of :class:`NetMesh`. Shares the same MeshNode."""

    def __init__(self, mesh: NetMesh) -> None: ...
    @property
    def public_key(self) -> str: ...
    @property
    def entity_id(self) -> bytes: ...
    @property
    def node_id(self) -> int: ...
    def peer_count(self) -> int: ...
    def discovered_nodes(self) -> int: ...
    def start(self) -> None: ...
    async def connect(
        self, peer_addr: str, peer_public_key: str, peer_node_id: int
    ) -> None: ...
    async def accept(self, peer_node_id: int) -> str: ...
    async def push_to(self, peer_addr: str, json: str) -> bool: ...
    async def claim_island_exclusive(
        self,
        tags_all: List[str],
        tags_any: List[str] = ...,
        tag_groups_all: List[List[str]] = ...,
        region: Optional[str] = None,
        min_units: Optional[int] = None,
        max_load: Optional[float] = None,
        max_p50_latency_us: Optional[int] = None,
        require_all: List[str] = ...,
        require_any: List[str] = ...,
        selection: Optional[str] = None,
        load_band_target: Optional[float] = None,
        prefer_capability: Optional[str] = None,
    ) -> Optional[ExclusiveIsland]:
        """See :meth:`NetMesh.claim_island_exclusive`."""
        ...
    async def poll(self, limit: int) -> List[StoredEvent]: ...
    def arrival_mark(self) -> str:
        """Where the node's arrivals stand now, as an opaque token: take it
        before a ``poll`` that may come back empty, then pass it to
        ``wait_for_arrivals``."""
        ...
    async def wait_for_arrivals(self, mark: str, timeout: float) -> bool:
        """Wait up to ``timeout`` seconds for events to arrive for ``poll``
        since ``mark``: ``True`` as soon as one does, ``False`` when the
        timeout passes first."""
        ...
    async def subscribe_channel(
        self,
        publisher_node_id: int,
        channel: str,
        token: Optional[bytes] = None,
    ) -> None: ...
    async def unsubscribe_channel(
        self, publisher_node_id: int, channel: str
    ) -> None: ...
    async def publish(
        self,
        channel: str,
        payload: bytes,
        *,
        reliability: Optional[str] = None,
        on_failure: Optional[str] = None,
        max_inflight: Optional[int] = None,
        max_wait_ms: Optional[int] = None,
    ) -> Dict[str, Any]: ...
    async def ensure_session(self, node_id: int, timeout_ms: int = 10_000) -> str: ...
    async def prove_identity_to(self, peer_node_id: int) -> None: ...
    async def announce_capabilities(self, caps: Dict[str, Any]) -> None: ...
    def open_stream(
        self,
        peer_node_id: int,
        stream_id: int,
        reliability: Optional[str] = None,
        window_bytes: int = ...,
        fairness_weight: int = 1,
    ) -> AsyncNetStream: ...
    def close_stream(self, peer_node_id: int, stream_id: int) -> None: ...
    def stream_stats(
        self, peer_node_id: int, stream_id: int
    ) -> Optional[NetStreamStats]: ...
    # Local capability discovery — synchronous, like NetMesh's. These
    # read the local fold and return the result directly; there is
    # nothing to await.
    def find_nodes(self, filter: Dict[str, Any]) -> List[int]: ...
    def capabilities_of(self, node_id: int) -> Optional[Dict[str, Any]]: ...
    def find_capabilities(self, filter: Dict[str, Any]) -> List[Dict[str, Any]]: ...
    def find_nodes_scoped(
        self, filter: Dict[str, Any], scope: Dict[str, Any]
    ) -> List[int]: ...
    def find_best_node(self, requirement: Dict[str, Any]) -> Optional[int]: ...
    def find_best_node_scoped(
        self, requirement: Dict[str, Any], scope: Dict[str, Any]
    ) -> Optional[int]: ...
    async def shutdown(self) -> None: ...
    def __repr__(self) -> str: ...

# ----- T1: mesh_rpc -----

class AsyncRpcStream:
    """PEP 525 async iterator over an nRPC server-streaming call."""

    def __aiter__(self) -> AsyncRpcStream: ...
    async def __anext__(self) -> bytes: ...
    def grant(self, n: int) -> None: ...
    def flow_controlled(self) -> bool: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...

class AsyncClientStreamCall:
    """Async client-streaming call handle."""

    async def send(self, body: bytes) -> None: ...
    async def finish(self) -> bytes: ...
    def call_id(self) -> int: ...
    def flow_controlled(self) -> bool: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...

class AsyncDuplexSink:
    """Send half of an async duplex call."""

    async def send(self, body: bytes) -> None: ...
    async def finish_sending(self) -> None: ...

class AsyncDuplexStream:
    """Receive half of an async duplex call. PEP 525 async iterator."""

    def __aiter__(self) -> AsyncDuplexStream: ...
    async def __anext__(self) -> bytes: ...

class AsyncDuplexCall:
    """Combined async duplex call. ``into_split()`` peels sink + stream halves."""

    def into_split(self) -> Tuple[AsyncDuplexSink, AsyncDuplexStream]: ...
    def call_id(self) -> int: ...
    def flow_controlled(self) -> bool: ...

class ServiceValidator:
    """A service's schemas, compiled once, ready to check JSON bodies.

    Build one per service and keep it: from a description you hold
    (``ServiceValidator.compile``) or from what a provider announced
    (``MeshRpc.service_validator``).

    A body that does not match raises ``RpcCodecError``: the message is
    ``nrpc:codec_encode:`` (a request) or ``nrpc:codec_decode:`` (a reply)
    followed by ``net-schema-violation:``.
    """

    @staticmethod
    def compile(
        service: str,
        *,
        input_schema: Optional[str] = None,
        output_schema: Optional[str] = None,
        codec: Optional[str] = None,
    ) -> "ServiceValidator": ...
    @property
    def service(self) -> str: ...
    @property
    def checks_requests(self) -> bool: ...
    @property
    def checks_replies(self) -> bool: ...
    def check_request(self, body: bytes) -> None: ...
    def check_reply(self, body: bytes) -> None: ...

class ServiceDescription:
    """What a service declares about itself, for as long as this is open.

    Returned by ``MeshRpc.describe_service`` / ``AsyncMeshRpc.describe_service``.
    ``close()`` withdraws the description; the service keeps running,
    announced by name alone. ``close`` is idempotent, and leaving the
    ``with`` block closes for you.

    The mesh owns the description: dropping this handle (``del``, refcount
    0) does NOT withdraw it. The mesh's ``shutdown()`` does.
    """

    @property
    def service(self) -> str: ...
    def close(self) -> None: ...
    def is_closed(self) -> bool: ...
    def __enter__(self) -> "ServiceDescription": ...
    def __exit__(
        self,
        exc_type: Optional[type],
        exc_value: Optional[BaseException],
        traceback: Optional[Any],
    ) -> bool: ...


def service_schema_fingerprint(
    *,
    input_schema: Optional[str] = None,
    output_schema: Optional[str] = None,
    codec: Optional[str] = None,
) -> Optional[str]:
    """The schema fingerprint of a description: what a provider declaring
    it announces, and what a caller can select providers on. ``None`` when
    it declares neither a schema nor a codec. Whitespace and key order in
    the schema text do not change it."""
    ...


class ServeHandle:
    """Handle to a registered nRPC service.

    Returned by ``MeshRpc.serve`` / ``AsyncMeshRpc.serve``. In-flight handlers
    continue to completion on ``close()``, but no new request is dispatched;
    ``close`` is idempotent, and leaving the ``with`` block closes for you.

    The mesh owns the service: dropping this handle (``del``, refcount 0)
    does NOT unregister it. Serving the same name again without ``close()``
    raises ``RpcError`` (the name is still being served); the mesh's
    ``shutdown()`` closes every service it holds.
    """

    def close(self) -> None: ...
    def is_closed(self) -> bool: ...
    def __enter__(self) -> "ServeHandle": ...
    def __exit__(
        self, exc_type: Any, exc_value: Any, traceback: Any
    ) -> bool: ...


class AsyncMeshRpc:
    """Async sibling of :class:`MeshRpc`."""

    def __init__(self, mesh: NetMesh) -> None: ...
    def serve(
        self,
        service: str,
        handler: Callable[[bytes], Any],
        handler_timeout_ms: Optional[int] = None,
        *,
        check_requests: bool = False,
        check_replies: bool = False,
    ) -> ServeHandle: ...
    async def call(
        self,
        target_node_id: int,
        service: str,
        request: bytes,
        opts: Optional[Dict[str, Any]] = None,
    ) -> bytes: ...
    async def call_service(
        self,
        service: str,
        request: bytes,
        opts: Optional[Dict[str, Any]] = None,
    ) -> bytes: ...
    def find_service_nodes(self, service: str) -> List[int]: ...
    def describe_service(
        self,
        service: str,
        *,
        input_schema: Optional[str] = None,
        output_schema: Optional[str] = None,
        codec: Optional[str] = None,
        contract: Optional[str] = None,
    ) -> ServiceDescription:
        """Declare what ``service`` says about itself: its request and
        response schemas (JSON Schema, as text), its codec and a contract
        version. Announced with the service while it is served publicly.
        Raises ``RpcError`` when the description is malformed, over a
        limit, a duplicate, or would make this node's announcement
        unsendable."""
        ...
    def service_validator(self, node_id: int, service: str) -> "ServiceValidator":
        """A validator compiled from what ``node_id`` announced about its
        ``service``. Raises when it is not announced, or not whole yet."""
        ...
    def service_descriptor(
        self, node_id: int, service: str
    ) -> Optional[Dict[str, Any]]:
        """What ``node_id`` announces about its ``service``, or ``None``
        when it is not known to announce the service at all."""
        ...
    def service_descriptors(
        self, service: str
    ) -> List[Tuple[int, Dict[str, Any]]]:
        """What each provider of ``service`` announces about it, by node
        id. Providers that disagree are reported as they are."""
        ...
    def node_services(self, node_id: int) -> List[Tuple[str, Dict[str, Any]]]:
        """Every service ``node_id`` announces, by name, with what each
        declares."""
        ...
    async def call_streaming(
        self,
        target_node_id: int,
        service: str,
        request: bytes,
        opts: Optional[Dict[str, Any]] = None,
    ) -> AsyncRpcStream: ...
    async def call_service_streaming(
        self,
        service: str,
        request: bytes,
        opts: Optional[Dict[str, Any]] = None,
    ) -> AsyncRpcStream: ...
    async def call_client_stream(
        self,
        target_node_id: int,
        service: str,
        opts: Optional[Dict[str, Any]] = None,
    ) -> AsyncClientStreamCall: ...
    async def call_duplex(
        self,
        target_node_id: int,
        service: str,
        opts: Optional[Dict[str, Any]] = None,
    ) -> AsyncDuplexCall: ...
    def serve_client_stream(
        self,
        service: str,
        handler: Callable[..., Any],
        handler_timeout_ms: Optional[int] = None,
    ) -> ServeHandle: ...
    def serve_duplex(
        self,
        service: str,
        handler: Callable[..., Any],
        handler_timeout_ms: Optional[int] = None,
    ) -> ServeHandle: ...
    def serve_streaming(
        self,
        service: str,
        handler: Callable[[bytes, ResponseSinkSend], Any],
        handler_timeout_ms: Optional[int] = None,
        *,
        check_requests: bool = False,
        check_replies: bool = False,
    ) -> ServeHandle: ...

# ----- T2: cortex -----

class WriteToken:
    """A write token: the write's origin, its channel and its seq there.

    Get one from the adapter that made the write (``adapter.token(seq)``) and
    hand it to that adapter's ``wait_for_token`` to block until the fold has
    applied it. No public constructor: sequence numbers are per channel.
    """

    @staticmethod
    def from_string(s: str) -> "WriteToken": ...
    @property
    def origin_hash(self) -> int: ...
    @property
    def channel_hash(self) -> int: ...
    @property
    def seq(self) -> int: ...
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...


class AsyncMemoryWatchIter:
    """PEP 525 async iterator over a memories watch."""

    def __aiter__(self) -> AsyncMemoryWatchIter: ...
    async def __anext__(self) -> List[Memory]: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...

class AsyncMemoriesAdapter:
    """Async sibling of :class:`MemoriesAdapter`."""

    def __init__(self, memories: MemoriesAdapter) -> None: ...
    def snapshot(self) -> Tuple[bytes, Optional[int]]: ...
    def store(
        self,
        id: int,
        content: str,
        tags: List[str],
        source: str,
        now_ns: int,
    ) -> int: ...
    def retag(self, id: int, tags: List[str], now_ns: int) -> int: ...
    def pin(self, id: int, now_ns: int) -> int: ...
    def unpin(self, id: int, now_ns: int) -> int: ...
    def delete(self, id: int) -> int: ...
    async def wait_for_seq(self, seq: int) -> None: ...
    def channel_hash(self) -> int: ...
    def token(self, seq: int) -> WriteToken: ...
    async def wait_for_token(
        self, token: WriteToken, deadline_ms: int = 1000
    ) -> None: ...
    def close(self) -> None: ...
    def is_running(self) -> bool: ...
    def count(self) -> int: ...
    def list_memories(
        self,
        *,
        source: Optional[str] = None,
        content_contains: Optional[str] = None,
        tag: Optional[str] = None,
        any_tag: Optional[List[str]] = None,
        all_tags: Optional[List[str]] = None,
        pinned: Optional[bool] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Memory]: ...
    async def watch_memories(
        self,
        *,
        source: Optional[str] = None,
        content_contains: Optional[str] = None,
        tag: Optional[str] = None,
        any_tag: Optional[List[str]] = None,
        all_tags: Optional[List[str]] = None,
        pinned: Optional[bool] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> AsyncMemoryWatchIter: ...
    async def snapshot_and_watch_memories(
        self,
        *,
        source: Optional[str] = None,
        content_contains: Optional[str] = None,
        tag: Optional[str] = None,
        any_tag: Optional[List[str]] = None,
        all_tags: Optional[List[str]] = None,
        pinned: Optional[bool] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Tuple[List[Memory], AsyncMemoryWatchIter]: ...

class AsyncTaskWatchIter:
    """PEP 525 async iterator over a tasks watch."""

    def __aiter__(self) -> AsyncTaskWatchIter: ...
    async def __anext__(self) -> List[Task]: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...

class AsyncTasksAdapter:
    """Async sibling of :class:`TasksAdapter`."""

    def __init__(self, tasks: TasksAdapter) -> None: ...
    def snapshot(self) -> Tuple[bytes, Optional[int]]: ...
    def create(self, id: int, title: str, now_ns: int) -> int: ...
    def rename(self, id: int, new_title: str, now_ns: int) -> int: ...
    def complete(self, id: int, now_ns: int) -> int: ...
    def delete(self, id: int) -> int: ...
    async def wait_for_seq(self, seq: int) -> None: ...
    def channel_hash(self) -> int: ...
    def token(self, seq: int) -> WriteToken: ...
    async def wait_for_token(
        self, token: WriteToken, deadline_ms: int = 1000
    ) -> None: ...
    def close(self) -> None: ...
    def is_running(self) -> bool: ...
    def count(self) -> int: ...
    def list_tasks(
        self,
        *,
        status: Optional[str] = None,
        title_contains: Optional[str] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Task]: ...
    async def watch_tasks(
        self,
        *,
        status: Optional[str] = None,
        title_contains: Optional[str] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> AsyncTaskWatchIter: ...
    async def snapshot_and_watch_tasks(
        self,
        *,
        status: Optional[str] = None,
        title_contains: Optional[str] = None,
        created_after_ns: Optional[int] = None,
        created_before_ns: Optional[int] = None,
        updated_after_ns: Optional[int] = None,
        updated_before_ns: Optional[int] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Tuple[List[Task], AsyncTaskWatchIter]: ...

class AsyncRedexTailIter:
    """PEP 525 async iterator over a Redex file tail."""

    def __aiter__(self) -> AsyncRedexTailIter: ...
    async def __anext__(self) -> RedexEvent: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...

class AsyncRedexFile:
    """Async sibling of :class:`RedexFile`."""

    def __init__(self, file: RedexFile) -> None: ...
    def append(self, payload: bytes) -> int: ...
    def append_batch(self, payloads: List[bytes]) -> Optional[int]: ...
    def read_range(self, start: int, end: int) -> List[RedexEvent]: ...
    def __len__(self) -> int: ...
    def sync(self) -> None: ...
    async def sweep_retention(self) -> None:
        """Awaitable :meth:`RedexFile.sweep_retention`. The sweep (and a
        persistent file's compaction) runs on a worker thread, off the
        event loop. Raises `RedexError` when the compaction failed."""
        ...
    def close(self) -> None: ...
    async def tail(self, from_seq: int = 0) -> AsyncRedexTailIter: ...

# ----- T2: compute -----

class AsyncMigrationHandle:
    """Async sibling of :class:`MigrationHandle`."""

    @property
    def origin_hash(self) -> int: ...
    @property
    def source_node(self) -> int: ...
    @property
    def target_node(self) -> int: ...
    def phase(self) -> Optional[str]: ...
    async def wait(self) -> None: ...
    async def wait_with_timeout(self, timeout_ms: int) -> None: ...
    async def cancel(self) -> None: ...
    def phases(self) -> MigrationPhasesIter: ...
    def __repr__(self) -> str: ...

class MigrationPhasesIter:
    """Iterator over a migration's phase names (``str``)."""

    def __iter__(self) -> "MigrationPhasesIter": ...
    def __next__(self) -> str: ...


class AsyncDaemonRuntime:
    """Async sibling of :class:`DaemonRuntime`."""

    def __init__(self, rt: DaemonRuntime) -> None: ...
    def is_ready(self) -> bool: ...
    def daemon_count(self) -> int: ...
    def register_factory(
        self, kind: str, factory: Callable[[], Any]
    ) -> None: ...
    def set_migration_limits(
        self,
        *,
        max_snapshot_bytes: Optional[int] = None,
        max_inflight_bytes: Optional[int] = None,
        max_log_bytes: Optional[int] = None,
        chunk_dir: Optional[str] = None,
    ) -> None:
        """Let daemons with more than 64 MiB of state move to or from this
        node. Call it before ``start``, which announces the limits."""
        ...
    async def start(self) -> None: ...
    async def shutdown(self) -> None: ...
    async def spawn(
        self,
        kind: str,
        identity: Identity,
        config: Optional[Dict[str, Any]] = None,
    ) -> DaemonHandle: ...
    async def spawn_from_snapshot(
        self,
        kind: str,
        identity: Identity,
        snapshot_bytes: bytes,
        config: Optional[Dict[str, Any]] = None,
    ) -> DaemonHandle: ...
    async def stop(self, origin_hash: int) -> None: ...
    async def snapshot(self, origin_hash: int) -> Optional[bytes]: ...
    async def deliver(
        self, origin_hash: int, event: CausalEvent
    ) -> List[bytes]: ...
    async def start_migration(
        self, origin_hash: int, source_node: int, target_node: int
    ) -> AsyncMigrationHandle: ...
    async def start_migration_with(
        self,
        origin_hash: int,
        source_node: int,
        target_node: int,
        opts: Dict[str, Any],
    ) -> AsyncMigrationHandle: ...
    def expect_migration(
        self,
        kind: str,
        origin_hash: int,
        config: Optional[Dict[str, Any]] = None,
    ) -> None: ...
    def register_migration_target_identity(
        self,
        kind: str,
        identity: Identity,
        config: Optional[Dict[str, Any]] = None,
    ) -> None: ...
    def frozen_daemons(self) -> List[Dict[str, Any]]: ...
    async def bring_back(self, origin_hash: int) -> bool: ...
    def migration_phase(self, origin_hash: int) -> Optional[str]: ...

# ----- T2: blob -----

class AsyncMeshBlobAdapter:
    """Async sibling of :class:`MeshBlobAdapter`."""

    def __init__(self, adapter: MeshBlobAdapter) -> None: ...
    def prometheus_text(self) -> str: ...
    def tree_node_cache_stats(self) -> Optional[Tuple[int, int, int, int]]: ...
    async def store(self, blob_ref: BlobRef, data: bytes) -> None: ...
    async def fetch(self, blob_ref: BlobRef) -> bytes: ...
    async def fetch_range(
        self, blob_ref: BlobRef, start: int, end: int
    ) -> bytes: ...
    async def exists(self, blob_ref: BlobRef) -> bool: ...
    async def repair_blob(
        self, blob_ref: BlobRef
    ) -> Tuple[int, int, int, int, int, int, int]: ...

async def async_blob_publish(
    adapter_id: str, uri: str, data: bytes
) -> bytes: ...
async def async_blob_resolve(adapter_id: str, payload: bytes) -> bytes: ...

# ----- T3: aggregator -----

class AsyncRegistryClient:
    """Async sibling of :class:`RegistryClient`."""

    def __init__(self, client: RegistryClient) -> None: ...
    @staticmethod
    def from_mesh(mesh: NetMesh) -> AsyncRegistryClient: ...
    def with_deadline(self, millis: int) -> AsyncRegistryClient: ...
    async def list(self, target_node_id: int) -> List[Dict[str, Any]]: ...
    async def spawn(
        self,
        target_node_id: int,
        template_name: str,
        group_name: str,
        replica_count: int,
    ) -> Dict[str, Any]: ...
    async def unregister(
        self, target_node_id: int, group_name: str
    ) -> bool: ...

class AsyncFoldQueryClient:
    """Async sibling of :class:`FoldQueryClient`."""

    def __init__(self, client: FoldQueryClient) -> None: ...
    @staticmethod
    def from_mesh(mesh: NetMesh) -> AsyncFoldQueryClient: ...
    def with_ttl(self, millis: int) -> AsyncFoldQueryClient: ...
    def with_deadline(self, millis: int) -> AsyncFoldQueryClient: ...
    async def query_latest(
        self, target_node_id: int, kind: int
    ) -> List[Dict[str, Any]]: ...
    async def query_summarize_now(
        self, target_node_id: int, kind: int
    ) -> List[Dict[str, Any]]: ...
    async def query_group_latest(
        self, target_node_id: int, kind: int, group: str | None = None
    ) -> List[Dict[str, Any]]: ...
    async def query_group_summarize_now(
        self, target_node_id: int, kind: int, group: str | None = None
    ) -> List[Dict[str, Any]]: ...
    def invalidate_cache(self) -> None: ...
    def invalidate_target(self, target_node_id: int) -> None: ...

# ----- T3: meshdb -----

class AsyncMeshQueryRunner:
    """Async sibling of :class:`MeshQueryRunner`."""

    def __init__(
        self, reader: InMemoryChainReader, enable_cache: bool = False
    ) -> None: ...
    @staticmethod
    def from_sync(runner: MeshQueryRunner) -> AsyncMeshQueryRunner: ...
    async def execute(
        self, query: MeshQuery, options: Optional[ExecuteOptions] = None
    ) -> List[ResultRow]: ...

# ----- T3: deck -----

class AsyncSnapshotStream:
    """PEP 525 async sibling of :class:`SnapshotStream`."""

    @staticmethod
    def from_sync(stream: SnapshotStream) -> AsyncSnapshotStream: ...
    def __aiter__(self) -> AsyncSnapshotStream: ...
    async def __anext__(self) -> str: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...

class AsyncStatusSummaryStream:
    """PEP 525 async sibling of :class:`StatusSummaryStream`."""

    @staticmethod
    def from_sync(stream: StatusSummaryStream) -> AsyncStatusSummaryStream: ...
    def __aiter__(self) -> AsyncStatusSummaryStream: ...
    async def __anext__(self) -> Dict[str, Any]: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...

class AsyncAdminCommands:
    """Async sibling of :class:`AdminCommands`."""

    async def drain(self, node: int, drain_for_ms: int) -> Dict[str, Any]: ...
    async def enter_maintenance(
        self, node: int, drain_for_ms: Optional[int] = None
    ) -> Dict[str, Any]: ...
    async def exit_maintenance(self, node: int) -> Dict[str, Any]: ...
    async def cordon(self, node: int) -> Dict[str, Any]: ...
    async def uncordon(self, node: int) -> Dict[str, Any]: ...
    async def drop_replicas(
        self, node: int, chains: List[int]
    ) -> Dict[str, Any]: ...
    async def invalidate_placement(self, node: int) -> Dict[str, Any]: ...
    async def restart_all_daemons(self, node: int) -> Dict[str, Any]: ...
    async def clear_avoid_list(self, node: int) -> Dict[str, Any]: ...

class AsyncDeckClient:
    """Async sibling of :class:`DeckClient`."""

    def __init__(self, client: DeckClient) -> None: ...
    @staticmethod
    def from_seed(
        operator_seed: bytes,
        meshos_config: Optional[Dict[str, Any]] = None,
        deck_config: Optional[Dict[str, Any]] = None,
    ) -> AsyncDeckClient: ...
    def identity(self) -> OperatorIdentity: ...
    def status(self) -> str: ...
    def status_summary(self) -> Dict[str, Any]: ...
    def snapshots(self) -> AsyncSnapshotStream: ...
    def status_summary_stream(self) -> AsyncStatusSummaryStream: ...
    @property
    def admin(self) -> AsyncAdminCommands: ...
    @property
    def ice(self) -> AsyncIceCommands: ...
    async def close(self) -> None: ...
    def __repr__(self) -> str: ...

class AsyncMeshOsDaemonHandle:
    """Async sibling of :class:`MeshOsDaemonHandle`. Constructed
    via :meth:`from_sync`; consumes the sync handle's inner."""

    @staticmethod
    def from_sync(handle: MeshOsDaemonHandle) -> AsyncMeshOsDaemonHandle: ...
    @property
    def daemon_id(self) -> int: ...
    @property
    def daemon_name(self) -> str: ...
    def try_next_control(self) -> Optional[Dict[str, Any]]: ...
    def control_closed(self) -> bool: ...
    async def next_control(
        self, timeout_ms: Optional[int] = None
    ) -> Optional[Dict[str, Any]]: ...
    def publish_log(self, level: str, message: str) -> None: ...
    def publish_capabilities(
        self, caps: Optional[Dict[str, Any]] = None
    ) -> None: ...
    async def graceful_shutdown(
        self, grace_ms: Optional[int] = None
    ) -> None: ...
    def __repr__(self) -> str: ...

class AsyncMeshOsDaemonSdk:
    """Async sibling of :class:`MeshOsDaemonSdk`. Constructed via
    :meth:`from_sync`; consumes the sync SDK's inner."""

    @staticmethod
    def from_sync(sdk: MeshOsDaemonSdk) -> AsyncMeshOsDaemonSdk: ...
    def register_daemon(
        self, daemon: Any, identity: Identity
    ) -> AsyncMeshOsDaemonHandle: ...
    def dropped_control_events(self) -> int: ...
    async def shutdown(self) -> None: ...
    def __repr__(self) -> str: ...

class AsyncSimulatedIceProposal:
    """Post-simulation husk. Only class exposing awaitable
    :meth:`commit`. Sync equivalent: :class:`SimulatedIceProposal`."""

    def blast_radius(self) -> str: ...
    @property
    def issued_at_ms(self) -> int: ...
    def blast_hash(self) -> bytes: ...
    def signing_payload(self) -> bytes: ...
    async def commit(
        self, signatures: List[Dict[str, Any]]
    ) -> Dict[str, Any]: ...
    def __repr__(self) -> str: ...

class AsyncIceProposal:
    """Pre-simulation husk. ``await proposal.simulate()`` yields an
    :class:`AsyncSimulatedIceProposal`. Sync equivalent:
    :class:`IceProposal`."""

    @property
    def issued_at_ms(self) -> int: ...
    async def simulate(self) -> AsyncSimulatedIceProposal: ...
    def __repr__(self) -> str: ...

class AsyncIceCommands:
    """Async sibling of :class:`IceCommands`. Factory methods stay
    sync — they only construct a proposal husk locally; the async
    work happens on ``await proposal.simulate()`` /
    ``await simulated.commit(...)``."""

    def freeze_cluster(self, ttl_ms: int) -> AsyncIceProposal: ...
    def flush_avoid_lists(
        self, scope: Dict[str, Any]
    ) -> AsyncIceProposal: ...
    def force_evict_replica(
        self, chain: int, victim: int
    ) -> AsyncIceProposal: ...
    def force_restart_daemon(
        self, id: int, name: str
    ) -> AsyncIceProposal: ...
    def force_cutover(
        self, chain: int, target: int
    ) -> AsyncIceProposal: ...
    def kill_migration(self, migration: int) -> AsyncIceProposal: ...
    def thaw_cluster(self) -> AsyncIceProposal: ...

class PinsError(Exception):
    """Pin-store failure: I/O reading/writing the store file, or a store
    file that exists but does not parse (corrupt stores error rather than
    silently dropping consent decisions). Message prefix: ``pins: ``."""

class CapabilityId:
    """A capability's canonical identity: ``provider/capability``. The
    provider is canonicalized (whitespace, ``0x``-hex node ids), so consent
    and pin records keyed through this type never miss a differently
    spelled twin. Frozen, hashable, comparable."""

    def __init__(self, provider: str, capability: str) -> None: ...
    @staticmethod
    def parse(s: str) -> "CapabilityId":
        """Parse the ``provider/capability`` display form (splits on the
        FIRST ``/``). Raises ``ValueError`` on a missing/empty half."""
        ...
    @property
    def provider(self) -> str: ...
    @property
    def capability(self) -> str: ...
    def display(self) -> str: ...
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...

def credential_requires_consent(status: str) -> bool:
    """Does a wire-declared credential status require local consent?
    Implements the core trust boundary: a wire ``"none"`` is NOT trusted
    (it gates like ``"unknown"``) — a discovered capability can only ever
    over-gate, never bypass consent."""
    ...

def default_pin_store_path() -> Optional[str]:
    """The per-user default pin-store path
    (``<local data>/net-mesh/mcp-pins.json``, falling back to the home
    directory), or ``None`` if neither resolves. The same file the
    ``net mcp pin`` CLI and a running ``net mcp serve`` shim use — pass it to
    :class:`PinStore` / :class:`AsyncPinStore` / ``CapabilityGateway`` to
    share consent decisions machine-wide without hard-coding the path."""
    ...

class ConsentPolicy:
    """The consumer-side consent gate: config allowlist + pinned set.
    With no entries EVERY discovered capability requires approval. The
    decision logic lives in the Rust SDK; this class only carries state."""

    def __init__(self) -> None: ...
    def allow(self, cap_id: "str | CapabilityId") -> None: ...
    def pin(self, cap_id: "str | CapabilityId") -> None: ...
    def unpin(self, cap_id: "str | CapabilityId") -> None: ...
    def is_pinned(self, cap_id: "str | CapabilityId") -> bool: ...
    def pinned(self) -> list[str]: ...
    def decide(self, cap_id: "str | CapabilityId", credential_status: str) -> str:
        """``"allowed"`` or ``"requires_approval"`` — the SDK enum's stable
        string form; never re-derive the gate in Python."""
        ...
    def requires_approval(
        self, cap_id: "str | CapabilityId", credential_status: str
    ) -> bool: ...
    def __repr__(self) -> str: ...

class PinStore:
    """Path-scoped handle on the persistent, machine-shared pin store —
    the same file the ``net mcp pin`` CLI and a running ``net mcp serve``
    shim use. Reads load a fresh snapshot; every mutation is a full
    locked load->apply->save transaction (cross-process advisory lock),
    with the GIL released. ``request`` is the model-callable verb (only
    ever writes ``"pending"``); ``approve``/``reject`` are operator verbs."""

    def __init__(self, path: str) -> None: ...
    @property
    def path(self) -> str: ...
    def request(self, cap_id: "str | CapabilityId") -> str: ...
    def approve(self, cap_id: "str | CapabilityId") -> bool: ...
    def reject(self, cap_id: "str | CapabilityId") -> bool: ...
    def is_approved(self, cap_id: "str | CapabilityId") -> bool: ...
    def state(self, cap_id: "str | CapabilityId") -> Optional[str]: ...
    def approved(self) -> List[str]: ...
    def pending(self) -> List[str]: ...
    def list(self) -> List[Tuple[str, str]]: ...
    def __repr__(self) -> str: ...

class AsyncPinStore:
    """Async dual of :class:`PinStore` — the same path-scoped,
    lock-protected operations as awaitables (the asyncio loop is never
    blocked on the cross-process lock)."""

    def __init__(self, path: str) -> None: ...
    @property
    def path(self) -> str: ...
    async def request(self, cap_id: "str | CapabilityId") -> str: ...
    async def approve(self, cap_id: "str | CapabilityId") -> bool: ...
    async def reject(self, cap_id: "str | CapabilityId") -> bool: ...
    async def is_approved(self, cap_id: "str | CapabilityId") -> bool: ...
    async def state(self, cap_id: "str | CapabilityId") -> Optional[str]: ...
    async def approved(self) -> List[str]: ...
    async def pending(self) -> List[str]: ...
    async def list(self) -> List[Tuple[str, str]]: ...
    async def snapshot_and_watch(self) -> Tuple[List[str], "AsyncPinWatcher"]:
        """Snapshot the currently-approved capabilities AND subscribe to
        changes, atomically. Returns ``(approved, watcher)`` — promote the
        snapshot, then ``async for change in watcher:`` for subsequent deltas.
        The subscription is an OS file watcher, so a cross-process
        ``net mcp pin approve`` (or another SDK client) arrives as an event,
        not a poll."""
        ...

    async def watch(self) -> "AsyncPinWatcher":
        """Subscribe to approved-pin changes, discarding the initial snapshot."""
        ...

    def __repr__(self) -> str: ...

class PinChange:
    """One approved-pin change, yielded by :class:`AsyncPinWatcher`: the
    capabilities newly approved and those no longer approved (display ids)
    since the previous event."""

    @property
    def added(self) -> list[str]: ...
    @property
    def removed(self) -> list[str]: ...
    def __repr__(self) -> str: ...

class AsyncPinWatcher:
    """An async iterator over approved-pin changes in the machine-shared store,
    backed by an OS file watcher (not polling). ``async for change in
    watcher:`` yields a :class:`PinChange` per approved-set delta."""

    def __aiter__(self) -> "AsyncPinWatcher": ...
    async def __anext__(self) -> PinChange: ...

def classify_mcp_server(
    program: str,
    args: list[str],
    envs: list[tuple[str, str]],
    credential_override: Optional[str] = None,
    force: bool = False,
) -> str:
    """Classify a wrapped MCP server's credential exposure:
    ``"credentialed"`` | ``"external_api"`` | ``"unknown"`` | ``"none"``.
    Conservative by construction — detection never yields the ungated
    ``"none"``; only ``credential_override="no-credentials"`` with
    ``force=True`` can. Only env KEYS drive detection; values never
    appear in the result."""
    ...

def lower_mcp_tool(
    tool_json: str,
    server_version: str,
    credential_status: str,
    substitutability: str = "provider_local",
) -> str:
    """Lower one MCP ``tools/list`` entry (JSON) to the Net discovery
    shape. Returns JSON: ``{"tool_id", "mcp_name", "descriptor",
    "bridge_metadata"}`` — classification labels only, never a secret."""
    ...

class CapabilityGateway:
    """The demand side of the bridge, natively — ``search`` / ``describe`` /
    ``invoke`` over the mesh with the consent gate applied *inside*, no stdio
    MCP shim in the middle. Built with the ``net`` + ``mcp`` features (the
    default wheel has both).

    Wraps a joined :class:`NetMesh` node and the machine-shared pin store (the
    same file ``net mcp pin`` and ``net mcp serve`` use, so an approval made
    anywhere is honored here). It applies the one Rust consent gate the shim
    also uses — describe -> validate arguments -> consent/pins -> invoke — so
    the native path and the MCP-compat path can never diverge.

    Every method returns a JSON **string** with a ``status`` discriminant and
    never raises for a gate outcome, so an embedding agent relays a pin
    instruction or lets a model self-repair a bad argument:

    - ``search(query)`` -> ``{"status":"ok","capabilities":[{cap_id, name,
      description, compat_tier, credential_status, providers,
      requires_approval}, ...]}``
    - ``describe(cap_id)`` -> ``{"status":"ok", cap_id, name, description,
      input_schema, output_schema, compat_tier, credential_status,
      substitutability, version, requires_approval}``
    - ``invoke(cap_id, arguments_json)`` -> ``{"status": "ok" |
      "requires_approval" | "requires_payment_approval" | "validation_error" |
      "denied" | "not_found" | "transport_error" | "no_daemon" | "error",
      ...}``. On ``ok`` inspect ``is_error`` for a tool-level failure; on
      ``requires_approval`` relay ``approve_command``; on
      ``requires_payment_approval`` relay ``{quote_id, policy_reason,
      approve_hint}`` — spend policy wants a human, the decision resolves
      through the payments consent surface, and nothing was charged. On a
      payment refusal (usually ``denied``) a ``failure`` object may ride
      *beside* ``error`` (never instead of it) when the provider attached the
      ``net.payment.failure@1`` schematic — the machine-actionable verdict:
      ``{object, code, stage, reason, message, retryable, recovery: {class,
      actor, safe_to_retry, safe_to_requote, next_action?}, handler_executed,
      funds_moved, prior_payment, quote_id?, tool_id?, ...}``. Branch on
      ``failure["reason"]`` / ``failure["recovery"]`` instead of parsing prose;
      unknown reasons and extra fields are tolerated (the schematic's ``@1``
      additive-forward-compat contract). Its absence means the refusal carried
      no schematic — fall back to ``error``.

    ``describe`` results additionally carry ``pricing_terms`` (the announced
    ``net.pricing.terms@1`` canonical JSON) when the capability is paid;
    ``null`` means free. Displaying a price never implies authorization to
    spend it.

    The methods release the GIL while the mesh call is in flight, so an
    ``async`` caller can await them off the event loop without blocking it::

        result = await asyncio.to_thread(gateway.invoke, cap_id, args_json)
    """

    # Both-or-neither is enforced at runtime (passing exactly one delegation
    # arg raises ValueError), so express the two valid signatures as overloads
    # — a partial call then fails static analysis instead of only at runtime.
    #
    # THE PAYMENT KEYWORDS MUST BE REPEATED ON EVERY OVERLOAD. When a class has
    # @overload declarations, a checker resolves calls against those ALONE and
    # never against the implementation signature below — so a keyword present
    # only there is a static error at every call site while working fine at
    # runtime. That is exactly what happened: the paid surface shipped with
    # these kwargs on the implementation only, and the first type-checked
    # caller (the skill's paid A2A example) failed with "Unexpected keyword
    # arguments ... for overloaded function". Add new constructor keywords in
    # all three places or none.
    @overload
    def __init__(
        self,
        mesh: "NetMesh",
        pin_store_path: Optional[str] = ...,
        *,
        payment_policy_path: Optional[str] = ...,
        payment_profile: Optional[str] = ...,
        payment_unsafe_mock_auto_allow: bool = ...,
        payment_signer_address: Optional[str] = ...,
        payment_signer: Optional[Callable[[str], str]] = ...,
        payment_signer_svm_address: Optional[str] = ...,
        payment_signer_svm: Optional[Callable[[str], str]] = ...,
        payment_signer_xrpl_address: Optional[str] = ...,
        payment_signer_xrpl: Optional[Callable[[str], str]] = ...,
        a2a_purchase_path: Optional[str] = ...,
    ) -> None: ...
    @overload
    def __init__(
        self,
        mesh: "NetMesh",
        pin_store_path: Optional[str],
        delegation_leaf: "Identity",
        delegation_chain: bytes,
        *,
        payment_policy_path: Optional[str] = ...,
        payment_profile: Optional[str] = ...,
        payment_unsafe_mock_auto_allow: bool = ...,
        payment_signer_address: Optional[str] = ...,
        payment_signer: Optional[Callable[[str], str]] = ...,
        payment_signer_svm_address: Optional[str] = ...,
        payment_signer_svm: Optional[Callable[[str], str]] = ...,
        payment_signer_xrpl_address: Optional[str] = ...,
        payment_signer_xrpl: Optional[Callable[[str], str]] = ...,
        a2a_purchase_path: Optional[str] = ...,
    ) -> None:
        """Build a gateway over a started ``mesh``. ``pin_store_path`` should
        be the machine-shared pin store so approvals are honored both ways;
        omit it to keep consent in-memory (every gated capability then always
        requires approval).

        Pass ``delegation_leaf`` (the gateway ``Identity`` handle) **and**
        ``delegation_chain`` (a serialized ``DelegationChain``) together to have
        every invoke carry a per-invoke signed delegation (Phase 3); a remote
        provider running a delegation gate then admits by verified delegation
        and audits this gateway's leaf. **Both or neither** — passing exactly
        one raises ``ValueError``.

        Pass ``payment_policy_path`` (the machine-shared spend-policy store)
        to enable paid capabilities: the invoke gate then clears them through
        the Rust payments flow (quote -> spend policy -> x402 payload -> pay
        over the mesh). ``payment_profile`` is ``"production"`` (the
        fail-closed default: every mock spend holds for approval) or
        ``"dev_test"`` (mock auto-allows under the configured limits);
        ``payment_unsafe_mock_auto_allow=True`` is the explicit unsafe flag
        for production-profile demos. Without ``payment_policy_path``, a paid
        capability fails closed as a structured ``denied`` — never a silent
        unpaid serve. Requires the ``payments`` build feature (the default
        wheel has it); passing payment kwargs on a build without it raises
        ``ValueError``.

        The payment identity is the node's mesh identity: quotes are issued
        to, spend is tracked against, and invocation proofs are signed by the
        same ed25519 identity peers see on the mesh.

        Real (non-mock) networks additionally need a settlement signer
        *reference*: pass ``payment_signer_address`` (the payer's ``0x…``
        address) **and** ``payment_signer`` (both or neither), a callable
        ``(typed_data_json: str) -> str`` that forwards the full EIP-712
        typed-data document to your wallet / KMS and returns the 65-byte
        ``0x…``-hex signature. Only the typed document and the signature
        cross the language boundary — there is no way to hand Net a private
        key, and the only thing this surface can ask your signer for is a
        logged, typed transfer authorization (never raw bytes). Enablement
        still requires the network in the spend policy's
        ``allowed_networks`` — the signer is capability, not consent.

        Solana and XRPL settlement use the same seam under their own
        namespaces: ``payment_signer_svm_address`` + ``payment_signer_svm``
        (a ``(intent_json: str) -> str`` returning the base64 partially-signed
        SVM transaction) and ``payment_signer_xrpl_address`` +
        ``payment_signer_xrpl`` (returning the hex presigned XRPL ``Payment``
        blob). Each pair is both-or-neither; an absent pair means that scheme
        is simply unavailable. The callable always sees a typed intent JSON,
        never key material — identical doctrine to the eip155 seam.

        Pass ``a2a_purchase_path`` (the durable purchase store, e.g.
        ``a2a-purchases.json``) to enable the paid agent-to-agent verbs
        :meth:`prepare_task` / :meth:`purchase_task` / :meth:`submit_task` /
        :meth:`a2a_attempts` / :meth:`a2a_resolve_attempt`. It holds one
        attempt per ``(caller, provider, task id)``, written before any
        network call, which is what makes a lost pay reply recoverable
        instead of a second charge — so it must be durable and
        single-owner, exactly like the spend-policy store. It requires
        ``payment_policy_path`` (a purchase store with no spend policy
        would record payments nothing authorized); without it the A2A
        verbs raise ``ValueError``."""
        ...

    @property
    def pin_store_path(self) -> Optional[str]:
        """The machine-shared pin store path this gateway consults, if any."""
        ...

    def search(self, query: str) -> str:
        """Search the mesh for capabilities matching ``query`` (substring over
        id / name / description). Returns the JSON described above; an empty
        index is ``ok`` with an empty list, never an error."""
        ...

    def describe(self, cap_id: str) -> str:
        """Full detail for one capability, including its input schema and the
        caller-side ``requires_approval`` flag. Returns the JSON described
        above."""
        ...

    def invoke(self, cap_id: str, arguments_json: str = "{}") -> str:
        """Invoke a capability through the consent gate. ``arguments_json`` is
        the tool's own arguments as a JSON object string. Returns the
        structured JSON described above; never raises for a gate outcome."""
        ...

    def approve_payment(self, quote_id: str) -> str:
        """Approve a held payment quote under operator policy, resolving a
        prior ``requires_payment_approval`` so the next :meth:`invoke`
        redeems it. Returns
        ``{"status":"ok","quote_id":...,"changed":bool}`` (``changed`` is
        whether the record moved to approved). This is the **operator**
        surface — the model-reachable :meth:`invoke` only ever *requests*
        approval; this grants it. Requires the gateway to have been built
        with ``payment_policy_path`` (else ``{"status":"no_payment_policy"}``)
        and the ``payments`` build feature (else ``{"status":"unsupported"}``)."""
        ...

    def reject_payment(self, quote_id: str) -> str:
        """Reject / remove a payment approval record. Returns
        ``{"status":"ok","quote_id":...,"changed":bool}`` (``changed`` is
        whether a record existed), or a structured
        ``no_payment_policy`` / ``unsupported`` / ``error``."""
        ...

    def pending_payments(self) -> str:
        """The quote ids awaiting approval, for a consent UX to render.
        Returns ``{"status":"ok","pending":[quote_id, ...]}``, or a
        structured ``no_payment_policy`` / ``unsupported`` / ``error``."""
        ...

    def spent_today(self, network: str, asset: str) -> str:
        """Today's reserved spend total for a ``(network, x402 asset)`` pair,
        as the canonical atomic-amount string. Returns
        ``{"status":"ok","network":...,"asset":...,"spent":"<atomic>"}``, or a
        structured ``no_payment_policy`` / ``unsupported`` / ``error``.
        ``network`` / ``asset`` are the x402 wire values (e.g.
        ``"mock:net"`` / ``"musd"``), matching the quote's requirements."""
        ...

    def prepare_task(
        self,
        target_node_id: int,
        service: str,
        prompt: str,
        context_refs: List[str] = ...,
        tags: List[str] = ...,
        task_id: Optional[str] = None,
    ) -> str:
        """**Paid A2A, step 1 — read-only on the money side.** Ask
        ``target_node_id`` to validate this brief and reserve capacity for it,
        and obtain a provider-signed quote bound to that exact reservation. No
        spend is reserved and no payment is made, so it is safe to call merely
        to display a price.

        Returns ``{"status": "ok" | "rejected" | "busy" | "retired" |
        "conflict", "prepared": {...}, "quote": {"quote_id", "amount",
        "network", "asset", "expires_at_ns"}}``. Keep ``prepared`` — it is the
        complete ``PreparedTask`` document (provider node, byte-exact brief,
        offer hash, reservation) that :meth:`purchase_task` /
        :meth:`submit_task` / :meth:`NetMesh.submit_task_paid` take back as a
        JSON string, and nothing is re-derived from it.

        ``busy`` means nothing was reserved and nothing was quoted — retry (it
        also covers a transport failure and a contended concurrent prepare).
        ``conflict`` means this id already names other work on this provider;
        ``rejected`` and ``retired`` are dead ends. A ``service`` the
        provider's catalog does not name is ``rejected``, not ``busy``: the
        provider answered with its offers and this was not among them, so no
        amount of retrying changes the answer.

        Exactly one attempt per ``(caller, provider, task_id)`` does the work:
        a concurrent call that finds a live prepare awaits it and returns the
        same reservation. ``task_id=None`` mints a random id; retaining one is
        what makes the purchase resumable across a crash. Needs
        ``payment_policy_path`` + ``a2a_purchase_path`` (else ``ValueError``)
        and the ``payments`` build feature."""
        ...

    def purchase_task(self, prepared_json: str) -> str:
        """**Paid A2A, step 2 — this is where money moves.** Consume the quote
        :meth:`prepare_task` stored for ``prepared_json`` and pay it under
        spend policy.

        Returns ``{"status": "paid" | "requires_payment_approval" | "denied" |
        "unknown" | "failed", "task_id", "quote_id", "proof": {...}?,
        "policy_reason"?, "approve_hint"?, "retryable"?, "funds_ambiguous"?}``.

        - ``paid`` carries the ``proof`` :meth:`submit_task` presents.
        - ``requires_payment_approval`` holds *this* quote for an operator:
          :meth:`approve_payment` on the quote id, then call this verb again.
        - ``denied`` with ``funds_ambiguous: False`` is proven
          non-settlement — nothing left this process, and a fresh
          :meth:`prepare_task` is allowed (re-running policy and approval).
        - ``denied`` with ``funds_ambiguous: True`` means an authorization was
          exposed first: the spend reservation is held and
          :meth:`a2a_resolve_attempt` is the only exit.
        - ``unknown`` is a lost reply, not a failure: call this verb again and
          it re-sends the *stored* payload rather than buying twice.

        Concurrent calls converge on the one stored attempt."""
        ...

    def submit_task(self, prepared_json: str) -> str:
        """**Paid A2A, step 3.** Submit ``prepared.brief`` with the **stored**
        proof, recording the outcome on the attempt.

        Returns ``{"status": "accepted" | "retry" | "unexecutable",
        "task_id", "message"?, "schematic"?}``. ``retry`` keeps the purchase
        good — re-submit the same proof, never re-purchase. ``unexecutable``
        means the provider will not execute this purchase; the payment
        evidence is retained and :meth:`a2a_resolve_attempt` is the exit.
        ``schematic`` (when the provider sent one) is
        ``{reason, safe_to_retry, safe_to_requote}``."""
        ...

    def a2a_attempts(self) -> str:
        """Every stored purchase attempt **this gateway's caller identity
        owns**, as a JSON array — the operator's queue. Rows written to the
        same store file by a different caller identity are not listed: an
        operator must not be invited to resolve an attempt it could not have
        paid for. Each row is ``{key: {caller_hex, provider_node, task_id},
        commitment, prepared?, quote_id?, quote_expires_at_ns?, state: {...},
        updated_at_ns, generation: {seq, incarnation}, retained}``.
        ``retained`` marks a superseded incarnation kept beside the live
        attempt that replaced it; its ``generation`` object is what
        :meth:`a2a_resolve_attempt` takes to close exactly that one. The
        financially unresolved states (``unknown``,
        ``refused_exposed``, ``paid_unexecutable``, and a ``paid`` attempt
        never submitted) are exempt from retention and stay until
        :meth:`a2a_resolve_attempt` closes them."""
        ...

    def set_a2a_org_caller(self, org_client: Any | None = None) -> None:
        """Install (or clear with ``None``) the organization identity the
        paid-A2A lifecycle presents to a PROTECTED provider.

        Required to reach a provider serving its catalog under
        ``principal="same_org"`` / ``"granted"``: all five A2A services
        register PROTECTED, so an ordinary session-peer call is never
        admitted. Applies to :meth:`prepare_task`, :meth:`purchase_task` and
        :meth:`submit_task` from the next call onward. Fail-loud: a target
        that is not an authorized provider of the service raises rather than
        silently downgrading to an unprotected call."""
        ...

    def a2a_resolve_attempt(
        self,
        task_id: str,
        outcome_json: str,
        provider_node: int | None = None,
        generation: str | None = None,
    ) -> None:
        """Close an attempt the automatic path cannot: ``unknown``, ``denied``
        with ``funds_ambiguous``, or ``unexecutable``.

        ``outcome_json`` is one of::

            {"resolution": "paid", "proof": {...}, "billing": {...}}
            {"resolution": "not_paid", "reason": "..."}
            {"resolution": "closed", "outcome": "refunded", "evidence": {...}}

        ``paid`` / ``not_paid`` resolve an ``unknown`` attempt from evidence
        the operator established out of band — ``not_paid`` re-opens the key
        for a fresh :meth:`prepare_task`. ``closed`` retires an ambiguous or
        unexecutable attempt (refunded, written off, executed elsewhere)
        keeping its evidence.

        A purchase key is ``(caller, provider_node, task_id)``; the caller
        half is this gateway's identity, so ``provider_node`` completes it and
        the attempt is resolved with no search. Omit it and ``task_id`` is
        resolved against this caller's own rows — unambiguous until the same
        id names attempts on two providers, in which case the ``ValueError``
        lists the provider node ids to pass here. Raises ``ValueError`` if no
        attempt carries ``task_id``.

        ``generation`` names one incarnation *within* a complete key: the
        row's own ``generation`` object from :meth:`a2a_attempts`, passed as
        its JSON text (``'{"seq": ..., "incarnation": ...}'``). Omit it to
        close the live attempt; pass it to close exactly that retained
        incarnation (written to the archive only, never touching the live
        one)."""
        ...

    def __repr__(self) -> str: ...

class AsyncCapabilityGateway:
    """Awaitable dual of :class:`CapabilityGateway` — the same ``search`` /
    ``describe`` / ``invoke`` as coroutines for ``asyncio`` code, resolving to
    the same structured JSON strings. Each awaits the gateway op on the mesh's
    own runtime, so mesh I/O stays on the right reactor. Present iff the wheel
    was built with the ``net`` + ``mcp`` features."""

    # Same overload rule as :class:`CapabilityGateway` — a keyword that exists only on
    # the implementation signature below is invisible to every type checker.
    # This twin has no a2a_purchase_path: the A2A caller verbs are sync-only.
    @overload
    def __init__(
        self,
        mesh: "NetMesh",
        pin_store_path: Optional[str] = ...,
        *,
        payment_policy_path: Optional[str] = ...,
        payment_profile: Optional[str] = ...,
        payment_unsafe_mock_auto_allow: bool = ...,
        payment_signer_address: Optional[str] = ...,
        payment_signer: Optional[Callable[[str], str]] = ...,
        payment_signer_svm_address: Optional[str] = ...,
        payment_signer_svm: Optional[Callable[[str], str]] = ...,
        payment_signer_xrpl_address: Optional[str] = ...,
        payment_signer_xrpl: Optional[Callable[[str], str]] = ...,
    ) -> None: ...
    @overload
    def __init__(
        self,
        mesh: "NetMesh",
        pin_store_path: Optional[str],
        delegation_leaf: "Identity",
        delegation_chain: bytes,
        *,
        payment_policy_path: Optional[str] = ...,
        payment_profile: Optional[str] = ...,
        payment_unsafe_mock_auto_allow: bool = ...,
        payment_signer_address: Optional[str] = ...,
        payment_signer: Optional[Callable[[str], str]] = ...,
        payment_signer_svm_address: Optional[str] = ...,
        payment_signer_svm: Optional[Callable[[str], str]] = ...,
        payment_signer_xrpl_address: Optional[str] = ...,
        payment_signer_xrpl: Optional[Callable[[str], str]] = ...,
    ) -> None:
        """Same as :class:`CapabilityGateway` — pass ``delegation_leaf`` +
        ``delegation_chain`` together (both or neither) to sign + attach a
        delegation on every invoke (Phase 3); pass ``payment_policy_path``
        (+ optional ``payment_profile`` / unsafe flag) to enable paid
        capabilities through the payments flow, and
        ``payment_signer_address`` + ``payment_signer`` (both or neither)
        for real-network settlement — see :class:`CapabilityGateway` for the
        signer-reference contract. The signer callable runs on a blocking
        worker thread, never on your event loop."""
        ...
    @property
    def pin_store_path(self) -> Optional[str]: ...
    async def search(self, query: str) -> str:
        """Awaitable :meth:`CapabilityGateway.search`."""
        ...

    async def describe(self, cap_id: str) -> str:
        """Awaitable :meth:`CapabilityGateway.describe`."""
        ...

    async def invoke(self, cap_id: str, arguments_json: str = "{}") -> str:
        """Awaitable :meth:`CapabilityGateway.invoke`."""
        ...

    async def approve_payment(self, quote_id: str) -> str:
        """Awaitable :meth:`CapabilityGateway.approve_payment`."""
        ...

    async def reject_payment(self, quote_id: str) -> str:
        """Awaitable :meth:`CapabilityGateway.reject_payment`."""
        ...

    async def pending_payments(self) -> str:
        """Awaitable :meth:`CapabilityGateway.pending_payments`."""
        ...

    async def spent_today(self, network: str, asset: str) -> str:
        """Awaitable :meth:`CapabilityGateway.spent_today`."""
        ...

    def __repr__(self) -> str: ...

class PaymentHttpClient:
    """Pay an **external x402 HTTP API** — the outbound two-way door, with
    the same spend policy, signers, and status vocabulary as
    :class:`CapabilityGateway`. Present iff the module was built with the
    ``payments-http`` feature, which is **in the default feature set** —
    so the published wheels carry it. A build that trims features down
    (``--no-default-features``) can leave it out, which is why the import
    is still guarded.

    :meth:`fetch_paid` GETs a URL and, if the server answers ``402``, runs
    the caller's own spend policy over a local pseudo-quote, signs, and
    retries — one call authors at most one payment attempt. There is no
    provider identity and no signed quote on this path: the external
    server's demand is the commercial fact, and the caller's spend engine
    (caps, network enablement, approvals) is the entire gate.
    """

    def __init__(
        self,
        payment_policy_path: str,
        payment_profile: Optional[str] = None,
        payment_unsafe_mock_auto_allow: bool = False,
        payment_signer_address: Optional[str] = None,
        payment_signer: Optional[Callable[[str], str]] = None,
        identity: Optional["Identity"] = None,
        destination_policy: Optional[str] = None,
    ) -> None:
        """Build a client over the shared spend-policy store at
        ``payment_policy_path`` (**required** — the spend gate). The payment
        kwargs mirror :class:`CapabilityGateway`: ``payment_profile``
        (``"production"`` default / ``"dev_test"``),
        ``payment_unsafe_mock_auto_allow``, and the real-network settlement
        signer *reference* ``payment_signer_address`` + ``payment_signer``
        (both or neither — a ``(typed_data_json: str) -> str`` EIP-712
        callback; key material never crosses the boundary). ``identity`` is
        an optional payer :class:`Identity` handle; omit it for an ephemeral
        one (the caller id is bookkeeping on this path — spend is tracked by
        ``(network, asset, day)``, not by caller).

        ``destination_policy`` is the SSRF guard: ``"public_only"``
        (default), ``"public_or_loopback"``, or ``"allow_private"``. An
        unknown value raises rather than falling back.

        The default is strict because this is the one door whose URL an
        agent can choose — a permissive default would put every
        integration one model-chosen URL away from an unauthenticated
        service on the same host. It is settable because a local or
        self-hosted x402 server has to be reachable by asking for it:
        pass ``"public_or_loopback"`` for a server on this machine, or
        ``"allow_private"`` for one on an internal network. There is no
        spelling that disables the guard entirely."""
        ...

    def fetch_paid(self, url: str) -> tuple[str, bytes]:
        """GET ``url``, paying if the server answers ``402``. Returns
        ``(status_json, body)``: ``status_json`` is
        ``{"status": "fetched" | "paid" | "requires_payment_approval" |
        "denied" | "provider_refused" | "transport_error", ...}`` (``paid``
        carries the byte-preserved ``settlement`` as base64;
        ``requires_payment_approval`` carries ``{quote_id, policy_reason,
        approve_hint}`` and did NOT retry) and ``body`` is the raw response
        bytes (empty for the non-body outcomes). Never raises for a payment
        outcome; releases the GIL while in flight."""
        ...

    def __repr__(self) -> str: ...

class AsyncPaymentHttpClient:
    """Awaitable dual of :class:`PaymentHttpClient` — :meth:`fetch_paid` as
    a coroutine, resolving to the same ``(status_json, body)`` tuple.
    Present iff built with the ``payments-http`` feature."""

    def __init__(
        self,
        payment_policy_path: str,
        payment_profile: Optional[str] = None,
        payment_unsafe_mock_auto_allow: bool = False,
        payment_signer_address: Optional[str] = None,
        payment_signer: Optional[Callable[[str], str]] = None,
        identity: Optional["Identity"] = None,
        destination_policy: Optional[str] = None,
    ) -> None:
        """Same as :class:`PaymentHttpClient`."""
        ...

    async def fetch_paid(self, url: str) -> tuple[str, bytes]:
        """Awaitable :meth:`PaymentHttpClient.fetch_paid`."""
        ...

    def __repr__(self) -> str: ...

def build_pricing_terms(
    provider_entity_id: bytes,
    capability: str,
    requirements_json: str,
    production_registry: bool = False,
) -> str:
    """Author the canonical ``net.pricing.terms@1`` JSON that prices a
    capability — the provider (supply) side of payments. Present iff the
    module was built with the ``payments`` feature.

    ``provider_entity_id`` is the node's 32-byte mesh entity id
    (``mesh.entity_id``) — the identity that will issue quotes for these terms;
    only the public id crosses, never a key. ``capability`` is the
    ``provider/capability`` display id. ``requirements_json`` is a JSON **array**
    of x402 ``PaymentRequirements`` objects using the camelCase wire names —
    ``scheme``, ``network``, ``amount`` (atomic string), ``asset``, ``payTo``,
    ``maxTimeoutSeconds`` (int), optional ``extra`` — one entry per acceptable
    ``(scheme, network, asset)``. Returns the canonical, byte-preserved terms
    string to hand to the priced-publish path or announce at discovery (opaque
    downstream; displaying a price never implies authorization to spend it).
    Raises ``ValueError`` on a non-32-byte id, malformed JSON, or an empty
    list.

    ``production_registry`` must match the provider that will quote these
    terms. A :class:`PaymentProvider` built with a real ``facilitator_url``
    issues quotes under the production registry revision (which drops the
    valueless ``mock:net`` asset), so its terms must be authored with
    ``True`` — read :attr:`PaymentProvider.registry_version` to see which
    revision a given provider is on. Announcing one revision while quoting
    under another leaves discovery metadata naming a registry the backend
    does not use. Every requirement is also checked against the selected
    registry, so terms cannot announce an asset that will never be
    quotable."""
    ...

class PaymentProvider:
    """A paid-capability provider over an embedded :class:`NetMesh` node — the
    supply side of payments (price + charge). Construction stands up one
    ``PaymentEngine`` behind the quote/pay wire; :meth:`publish_paid_tools`
    publishes priced tools gated by that same engine, so a quote paid over the
    wire is the quote the gate redeems (at-most-once, after payment). Present
    iff the module was built with the ``payments`` **and** ``publish`` features
    (the default wheel has both). Hold the instance to keep the wire served."""

    def __init__(
        self,
        mesh: "NetMesh",
        state_path: str,
        billing_log_path: Optional[str] = None,
        facilitator_url: Optional[str] = None,
        facilitator_auth_token: Optional[str] = None,
        unsafe_dev_mock_facilitator: bool = False,
        require_invocation_binding: bool = True,
    ) -> None:
        """Build a provider over a started ``mesh``. ``state_path`` is the
        settlement store file — it holds the replay/idempotency index and
        **must be durable + single-owner** (a temp path loses paid quotes across
        restarts). ``billing_log_path`` optionally records the immutable
        ``net.billing.event@1`` stream.

        **A settlement backend must be chosen explicitly.** Pass
        ``facilitator_url`` (plus ``facilitator_auth_token`` where the
        facilitator requires one) to settle for real, or
        ``unsafe_dev_mock_facilitator=True`` to settle against the in-process
        mock, which moves no value. Neither is an error, and both is an error:
        a provider that has not said how it settles is one whose operator has
        not decided, and guessing "mock" for them is how a simulator ends up in
        front of real customers.

        ``require_invocation_binding`` defaults to ``True``: a paid invocation
        is refused unless the caller presents the paying identity's signature
        over the invocation-binding transcript. Without it the quote id alone
        redeems, and a quote id is not a secret — it rides a request header on
        every paid invoke and is carried on the billing event. Pass ``False``
        only for callers that predate the binding.

        Raises ``ValueError`` on a bad backend choice, and — when built without
        the ``payments-http`` feature — on a ``facilitator_url``, rather than
        silently downgrading it to the mock."""
        ...

    @property
    def provider_entity_id(self) -> bytes:
        """The node's 32-byte mesh entity id — the provider identity these tools
        price + quote under. Pass it to :func:`build_pricing_terms`."""
        ...

    def pricing_terms(self, capability: str, requirements_json: str) -> str:
        """Author this provider's ``net.pricing.terms@1`` for ``capability``,
        against **the registry its own engine quotes under**.

        The same authoring as :func:`build_pricing_terms`, minus the two ways
        to get it wrong: that function takes the provider id and a
        ``production_registry`` flag as separate arguments, and either can
        disagree with the provider that will serve the quotes. Announce the dev
        revision while quoting under the production one and a caller picks an
        asset the backend will never quote, then gets refused with nothing to
        fall back to. Here both come from the engine.

        ``requirements_json`` is the same JSON array of x402
        ``PaymentRequirements`` objects. Every entry is checked against the
        registry first, so this raises ``ValueError`` rather than announcing
        something unquotable."""
        ...

    @property
    def registry_version(self) -> str:
        """The asset registry revision this provider issues quotes under —
        ``"net-production-1"`` behind a real facilitator, ``"net-default-1"``
        behind the mock (which additionally carries the valueless ``mock:net``
        asset).

        Two uses. It tells :func:`build_pricing_terms` which revision to author
        against (``production_registry=True`` iff this reads
        ``"net-production-1"``), so announced terms and issued quotes name the
        same revision. And it makes the settlement backend *observable*: the
        one failure this surface must never have is quietly falling back to the
        mock for an operator who configured a facilitator URL."""
        ...

    def read_billing(self) -> List[str]:
        """The immutable billing events this provider recorded, oldest first —
        each a ``net.billing.event@1`` JSON string. Read-only (billing is
        emitted by the engine; this only reads). Requires a ``billing_log_path``
        at construction, else raises ``ValueError``."""
        ...

    def publish_paid_tools(
        self,
        tools: List[Tuple[str, Optional[str], str]],
        callback: Any,
        pricing: Dict[str, str],
        version: str = ...,
        owner_origin: Optional[int] = ...,
        allow_any_caller: bool = ...,
    ) -> "LocalPublicationHandle":
        """Publish priced tools gated by this provider's payment engine.
        ``tools`` is a list of ``(name, description|None, input_schema_json)``;
        ``callback`` is the same async invoker as ``NetMesh.publish_tools``;
        ``pricing`` maps a tool name to its ``net.pricing.terms@1`` JSON (from
        :func:`build_pricing_terms`). A priced tool serves only **after** its
        quote is paid + redeemed. Fail-closed: an empty ``pricing`` map raises
        ``ValueError`` (use ``NetMesh.publish_tools`` for free tools); a pricing
        key naming no published tool is a publish error. ``version`` /
        ``owner_origin`` / ``allow_any_caller`` are as on
        ``NetMesh.publish_tools``. Hold the returned handle to keep serving."""
        ...

    def serve_a2a_configured(
        self,
        callback: Any,
        services: Dict[str, Dict[str, Any]],
        journal_path: str,
        *,
        principal: str = "session_peer",
        preflight: Optional[Any] = None,
    ) -> "A2aServeHandle":
        """Serve the **configured** (catalog-driven) agent-to-agent task
        lifecycle on this provider's node: paid services gated by this
        provider's own payment engine, every admission recorded durably in the
        journal at ``journal_path``. Requires the ``a2a`` build feature
        alongside ``payments``.

        ``callback`` is the async task executor — the free
        ``NetMesh.serve_a2a`` signature plus two **keyword** arguments:
        ``async (task_id, prompt, context_refs, tags, *, service, revision)
        -> str`` returning the result's artifact ref.

        ``services`` maps a service id to its offer::

            {"summarize": {
                "revision": "r1",
                "pricing_terms": provider.pricing_terms(
                    "net.a2a.task/summarize", requirements_json),
                "bounds": {"max_prompt_bytes": 1024, "max_context_refs": 8,
                           "max_tags": 8, "max_tag_bytes": 64,
                           "max_in_flight": 4},
                "reservation_ttl_secs": 300,
                "reservation_retention_secs": 86400,
                "retention_secs": 3600,
                "description": "summarize a document"}}

        ``pricing_terms`` is the free/paid selector: present prices the
        service, ``None`` (or absent) serves it for nothing. A paid service is
        **never** served free — an announced price with no gate, terms on a
        free service, or a catalog key disagreeing with its own offer all
        raise ``ValueError`` here rather than registering anything.

        ``principal`` chooses who a submission is attributed to:
        ``"session_peer"`` (the AEAD-authenticated session peer — direct
        sessions only) or ``"same_org"`` / ``"granted"`` (the entity an
        organization admission proof names, which additionally enforces
        payer == caller on every paid admission).

        ``preflight`` is the application's own admission check, an async
        callable ``(owner_json, offer_json, brief_json) -> None | str``
        returning ``None`` to admit or a reason to refuse. It runs at prepare
        **and again** at submit, so it must be pure.

        Raises :class:`JournalOwnedElsewhere` if another live holder already
        owns ``journal_path``. Hold the returned handle to keep accepting
        tasks."""
        ...

    def a2a_unresolved(self) -> str:
        """The **unresolved-financial** admissions, as a JSON array of
        admission records: money may have moved and the outcome is not
        recorded (``paid``, ``launched`` without a terminal, or
        ``reconcile``). Each row is ``{owner: {kind, node?, entity?}, task_id,
        service_id, revision, admission_id?, commitment, brief, paid,
        retention_secs, reservation_retention_secs, state: {...}, updated_at,
        attempts: [...]}``.

        This class is never pruned automatically — by design. It is the
        operator's queue, and :meth:`a2a_resolve` is its only exit. Raises
        ``ValueError`` before :meth:`serve_a2a_configured` has opened a
        journal. Requires the ``a2a`` build feature."""
        ...

    def a2a_resolve(
        self,
        owner_json: str,
        task_id: str,
        state_json: str,
        *,
        generation: int | None = None,
    ) -> None:
        """Resolve one unresolved-financial admission to a terminal state:
        ``owner_json`` and ``task_id`` exactly as they appear on an
        :meth:`a2a_unresolved` row, ``state_json`` the ``TaskState`` the
        operator established — e.g. ``{"state": "completed", "result_ref":
        "blob://x"}``, ``{"state": "failed", "error": "..."}``.

        Operator surface: it records what a human established out of band. It
        never relaunches the work, and the launch ledger still bars a second
        execution of the same admission afterwards. Requires the ``a2a``
        build feature."""
        ...


# ---------------------------------------------------------------------------
# Organization capability auth (OSDK-L Workstream P, the `org` feature)
# ---------------------------------------------------------------------------

class OrgError(Exception):
    """Base for organization capability errors."""
    ...

class OrgCredentialsError(OrgError):
    """Local: the credential set could not authorize this call."""
    ...

class OrgDiscoveryError(OrgError):
    """Local: no provider this credential set may call was found."""
    ...

class OrgAdmissionDeniedError(OrgError):
    """Remote: the provider's admission engine refused the call."""
    ...

class OrgUnclassifiedError(OrgError):
    """The `org:` vocabulary could not be parsed — an internal compatibility
    failure, not an admission result."""
    ...

class OrgCredentials:
    """A validated organization credential set.

    Public signed credentials cross as ``bytes``; audience secrets cross as
    file **paths** and never as bytes, so the raw discovery key is never in
    Python memory. Consumed by :meth:`OrgClient.bind`."""

    def __init__(
        self,
        membership: bytes,
        dispatcher: bytes,
        grants: List[bytes],
        audience_secret_paths: List[str],
    ) -> None: ...

class OrgClient:
    """A credential set bound to a live mesh — the caller half of the facade.

    Close it when done (context-manager supported): ``close()`` drops the
    audience lease and the node reference. Teardown order:
    ``org_client.close()`` -> ``serve_handle.close()`` -> ``mesh.shutdown()``."""

    @staticmethod
    def bind(mesh: Any, credentials: OrgCredentials) -> "OrgClient": ...
    def call(self, service: str, request: bytes) -> bytes: ...
    def prepare(self, service: str) -> int: ...
    def call_exported(self, service: str, request: bytes) -> bytes: ...
    def call_streaming(
        self,
        service: str,
        request: bytes,
        deadline_ms: int = ...,
        cancel_token: int = ...,
    ) -> "RpcStream":
        """Call a protected service whose response is a STREAM — one request in,
        byte chunks out, over the existing :class:`RpcStream` (§4.4). The
        provider is pinned for the whole stream and the call is never retried;
        dropping / ``close()``-ing the stream emits exactly one CANCEL.
        Midstream errors classify through the ``org:`` vocabulary (the
        :class:`OrgError` family), not the ``RpcError`` family. ``deadline_ms
        == 0`` is the facade's 300 s default, never "none"; ``cancel_token ==
        0`` means uncancellable (see :meth:`reserve_cancel_token`)."""
        ...
    def call_client_stream(
        self, service: str, deadline_ms: int = ..., cancel_token: int = ...
    ) -> "ClientStreamCall":
        """Call a protected service with a STREAM OF REQUESTS and one terminal
        response, over the existing :class:`ClientStreamCall` (§4.4). ``send``
        pushes items (the signed opening rides the first), ``finish`` awaits the
        terminal response. Same deadline / cancel-token / ``org:`` error
        semantics as :meth:`call_streaming`."""
        ...
    def call_duplex(
        self, service: str, deadline_ms: int = ..., cancel_token: int = ...
    ) -> "DuplexCall":
        """Call a protected service BIDIRECTIONALLY, over the existing
        :class:`DuplexCall` (§4.4). Same deadline / cancel-token / ``org:``
        error semantics as :meth:`call_streaming`."""
        ...
    def reserve_cancel_token(self) -> int:
        """Reserve a cancel token for a subsequent streaming call — reserve
        BEFORE the call, pass it as ``cancel_token=...``, fire it with
        :meth:`cancel`."""
        ...
    def cancel(self, token: int) -> None:
        """Cancel the one in-flight call bound to ``token``. Idempotent; a
        no-op for ``0`` or an unused token. Never retries the call."""
        ...
    @property
    def acting_org(self) -> bytes: ...
    @property
    def caller(self) -> bytes: ...
    @property
    def is_closed(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> "OrgClient": ...
    def __exit__(self, *exc: object) -> bool: ...

class AsyncOrgClient:
    """The async caller half of the facade (§4.4): the async forms of
    ``OrgClient``'s streaming verbs, returning awaitables that resolve to the
    existing ``Async*`` handle classes.

    Same authority semantics as :class:`OrgClient` — one plan per call, the
    provider pinned, never retried, the facade's finite default lifetime when
    ``deadline_ms == 0``, and midstream errors through the ``org:``
    vocabulary. Cancellation is the asyncio story, at its exact levels:
    ``task.cancel()`` (or ``asyncio.wait_for`` expiry) on any await of the
    construction or of the returned handle fires the substrate's cancel token
    — the per-stream cancel watcher tears the call down locally at once (the
    response side EOFs while the handle lives) — and the WIRE CANCEL that
    retires the provider-side call rides the handle's ``close()``/drop (the
    per-shape Drop contract). Cancellation is never a handler-side event (the
    full contract text is embedded in :func:`serve_org_streaming`). Deliberately
    no ``cancel_token`` parameter: the bridge mints and owns the token. Teardown
    order: ``client.close()`` -> ``serve_handle.close()`` -> ``mesh.shutdown()``."""

    @staticmethod
    def bind(mesh: Any, credentials: OrgCredentials) -> "AsyncOrgClient": ...
    async def prepare(self, service: str) -> int: ...
    async def call_streaming(
        self, service: str, request: bytes, deadline_ms: int = ...
    ) -> "AsyncRpcStream":
        """Await to open a protected streaming-response call."""
        ...
    async def call_client_stream(
        self, service: str, deadline_ms: int = ...
    ) -> "AsyncClientStreamCall":
        """Await to open a protected client-streaming call."""
        ...
    async def call_duplex(
        self, service: str, deadline_ms: int = ...
    ) -> "AsyncDuplexCall":
        """Await to open a protected duplex call."""
        ...
    @property
    def acting_org(self) -> bytes: ...
    @property
    def caller(self) -> bytes: ...
    @property
    def is_closed(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> "AsyncOrgClient": ...
    def __exit__(self, *exc: object) -> bool: ...

class OrgServeHandle:
    """Handle for a served organization service. ``close()`` unregisters;
    dropping the handle does not (the mesh owns the service until
    ``close()`` or its ``shutdown()``)."""

    @property
    def is_closed(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> "OrgServeHandle": ...
    def __exit__(self, *exc: object) -> bool: ...

def serve_org(
    mesh: Any,
    service: str,
    access: str,
    handler: Callable[[dict, bytes], bytes],
    handler_timeout_ms: Optional[int] = ...,
) -> OrgServeHandle:
    """Serve a protected, privately-discoverable service. ``access`` is
    ``"same_org"`` or ``"granted"``. The handler is
    ``handler(caller: dict, request: bytes) -> bytes`` and must be callable
    (checked at registration).

    ``handler_timeout_ms`` bounds how long the provider WAITS for the handler's
    reply before returning an internal error to the caller; ``0`` means
    effectively infinite (no bound). The handler runs on a blocking thread and
    is not interrupted when the wait elapses (same as the nRPC handler)."""
    ...

def serve_org_streaming(
    mesh: Any,
    service: str,
    access: str,
    handler: Callable[[dict, bytes, "ResponseSinkSend"], Any],
    handler_timeout_ms: Optional[int] = ...,
) -> OrgServeHandle:
    """Serve a protected, privately-discoverable service whose response is a
    STREAM (§4.4). ``access`` is ``"same_org"`` or ``"granted"``. The handler is
    ``handler(caller: dict, request: bytes, sink: ResponseSinkSend) -> None``
    (a ``def`` or an ``async def``): ``caller`` carries the five verified fields
    plus ``is_same_org``, chunks go out through ``sink.send(bytes)``, and the
    substrate emits the terminal frame at handler return. Raising surfaces as
    an application error, never as an admission denial. A non-callable handler
    is refused at registration.

    ``handler_timeout_ms`` is ``serve_org``'s bounded wait (``0`` = effectively
    infinite); the handler is not interrupted when it elapses.

    **Handler-drop contract (Specification §2.2 — the F-S3.1-2 level).** A protected
    call runs under a per-call retire supervisor. On retirement — caller CANCEL or
    the caller handle's ``close()``/drop, the call deadline, revocation, session
    replacement, ``serve_handle.close()`` against an in-flight call, or node
    shutdown — the supervisor drops the handler future **without a final poll**.
    Cancellation is observed ONLY through the retirement observables (the request
    input fences to EOF where the shape has one; library-controlled sinks stop
    admitting output) and NEVER as a handler-side event: a ``def`` handler's
    blocking thread cannot be interrupted and runs to whatever point it reaches
    (its return value is discarded, its performed effects are not recalled); an
    ``async def`` handler's coroutine MAY see ``asyncio.CancelledError`` at an
    ``await`` as best-effort teardown machinery, but it may equally never be
    resumed to observe anything — never rely on it.

    Diagnostics level: the ``RequestStreamRecv`` of the streaming org verbs
    carries chunks + the retire signal only — its raw-transport diagnostic
    getters (``caller_origin``, ``call_id``, ``deadline_ns``, ``headers``) are
    unpopulated (0 / empty); attribution rides the verified ``caller`` dict."""
    ...

def serve_org_client_stream(
    mesh: Any,
    service: str,
    access: str,
    handler: Callable[[dict, "RequestStreamRecv"], bytes],
    handler_timeout_ms: Optional[int] = ...,
) -> OrgServeHandle:
    """Serve a protected, privately-discoverable service with a STREAM OF
    REQUESTS and one terminal response (§4.4). The handler is
    ``handler(caller: dict, stream: RequestStreamRecv) -> bytes`` (a ``def`` or
    an ``async def``): iterate ``stream`` to drain the upload — it fences to EOF
    on retirement — and return the terminal response as ``bytes``. Same
    registration / timeout / handler-drop contract and diagnostics level as
    :func:`serve_org_streaming`, which embeds the full contract text."""
    ...

def serve_org_duplex(
    mesh: Any,
    service: str,
    access: str,
    handler: Callable[[dict, "RequestStreamRecv", "ResponseSinkSend"], Any],
    handler_timeout_ms: Optional[int] = ...,
) -> OrgServeHandle:
    """Serve a protected, privately-discoverable service BIDIRECTIONALLY
    (§4.4). The handler is ``handler(caller: dict, stream: RequestStreamRecv,
    sink: ResponseSinkSend) -> None`` (a ``def`` or an ``async def``): drain
    ``stream``, emit through ``sink.send(bytes)``; the substrate emits the
    terminal frame at handler return. Same registration / timeout /
    handler-drop contract and diagnostics level as
    :func:`serve_org_streaming`, which embeds the full contract text."""
    ...

def install_org_authority(mesh: Any, authority_dir: str) -> None:
    """Install an adopted node authority from the directory ``net node adopt``
    wrote. Required before ``OrgClient.bind`` or a ``"granted"`` ``serve_org``."""
    ...

def install_provider_grant_audience(
    mesh: Any, grant: bytes, audience_secret_path: str
) -> None:
    """Install a provider grant audience (grant wire bytes + secret file PATH)
    so a ``"granted"`` service can seal envelopes."""
    ...

def set_session_membership(
    mesh: Any, partners: Sequence[bytes] = ..., *, anyone: bool = False
) -> None:
    """Say whose sessions this node accepts once it belongs to an organization:
    its own organization's current members, those of ``partners`` (32 raw bytes
    each; their nodes have to list this one's organization as well), or, with
    ``anyone``, everyone with the mesh key. Applies to new sessions."""
    ...

def present_membership(mesh: Any, membership: bytes) -> None:
    """Show a membership certificate (wire bytes) when this node connects. For a
    node that no organization has adopted, such as a client: a node that belongs
    to an organization accepts its members only. The certificate has to name
    this node's identity; anything else raises ``ValueError``."""
    ...

def require_fresh_org_revocations(
    mesh: Any, org: bytes, max_age_secs: Optional[int]
) -> None:
    """As a provider, refuse callers acting for ``org`` (32 raw bytes) unless
    this node holds signed revocation material from that org issued within
    ``max_age_secs``; ``None`` lifts the requirement."""
    ...

def foreign_revocation_unverified_admissions(mesh: Any) -> int:
    """Cross-org admissions made with no revocation material at all from the
    caller's org."""
    ...

# ---------------------------------------------------------------------------
# Subnet authority (SSDK S4b, the `org` feature)
# ---------------------------------------------------------------------------

class SubnetProvisionError(Exception):
    """A subnet provisioning/configuration failure — the stable ``subnet:<kind>``
    envelope. Always LOCAL and startup-shaped; never a call-path domain. The
    ``kind`` attribute (set by ``net.subnet.classify_subnet_error``) is a core
    reason code or a local configuration kind."""
    ...

def serve_subnet_exported(
    mesh: Any,
    service: str,
    export_name: str,
    handler: Callable[[dict, bytes], bytes],
    handler_timeout_ms: Optional[int] = ...,
) -> OrgServeHandle:
    """Serve a subnet-exported, org-protected service against a NAMED export
    configured at mesh construction. An unknown ``export_name`` raises
    :class:`SubnetProvisionError` (kind ``unknown_export_name``) before anything
    is registered or announced. The handler is
    ``handler(caller: dict, request: bytes) -> bytes``; announcement visibility
    is always public and the external caller never joins this node's subnet."""
    ...

def install_subnet_gateway_credentials(
    mesh: Any, credential_sets: List[bytes]
) -> None:
    """Install this node's own gateway credential sets — WHOLESALE REPLACE. Every
    artifact decodes before anything installs; one malformed set refuses the
    whole batch with no node-state mutation."""
    ...

def declare_subnet_boundaries(mesh: Any, declaration: dict) -> None:
    """Declare this node's protected boundary inventory — also wholesale.
    ``declaration`` is
    ``{"authority_hex": str, "topology_epoch": int, "boundaries": List[List[int]]}``."""
    ...

def apply_subnet_control_fact(mesh: Any, fact: bytes) -> dict:
    """Apply one signed control fact from its outer wire frame — the one door for
    floors and descriptive facts. Returns ``{"kind": str, "applied": bool}``;
    ``applied=False`` is an authenticated stale/idempotent outcome."""
    ...


# === COMPLETING THE STUB: declarations recovered from the pyo3 source ===
#
# These symbols are real exports of `net._net` that the stub does not declare
# above. Every signature below was read from the Rust `#[pyclass]` /
# `#[pymethods]` / `#[pyfunction]` source, NOT introspected from the built
# module: pyo3 exposes a constructor `__text_signature__` and nothing else, so
# an introspected stub would have invented method signatures and return types.


# --------------------------------------------------------------------------
# Cortex surface
# --------------------------------------------------------------------------

class AsyncToolWatchIter:
    """Async iterator (``async for change in iter:``) over the live
    ``watch_tools`` stream. Each yield is a JSON-encoded ``ToolListChange``."""

    def __aiter__(self) -> AsyncToolWatchIter: ...
    async def __anext__(self) -> str: ...
    def close(self) -> None:
        """Stop the iterator. Idempotent. Subsequent ``__anext__`` calls
        raise ``StopAsyncIteration``."""
        ...
    async def aclose(self) -> None:
        """Async alias for :meth:`close` so users can write
        ``await iter.aclose()``."""
        ...


# --------------------------------------------------------------------------
# Deck surface
# --------------------------------------------------------------------------

class LogStream:
    """Live log stream as a sync Python iterator.

    Each ``__next__`` blocks until the next record matching the
    filter publishes, or raises ``StopIteration`` when the
    underlying stream's substrate runtime shuts down.
    """

    def __iter__(self) -> "LogStream": ...
    def __next__(self) -> Dict[str, Any]:
        """Next log record as a dict with keys seq, ts_ms, level,
        daemon_id, node_id, message. Blocks until one is published."""
        ...
    def close(self) -> None:
        """Close the stream; subsequent ``__next__`` raises
        ``DeckSdkError`` with kind ``stream_closed``."""
        ...

class FailureStream:
    """Live failure stream as a sync Python iterator.

    Each ``__next__`` blocks until the next failure record
    publishes, or raises ``StopIteration`` when the underlying
    stream's substrate runtime shuts down.
    """

    def __iter__(self) -> "FailureStream": ...
    def __next__(self) -> Dict[str, Any]:
        """Next failure record as a dict with keys seq, source,
        reason, recorded_at_ms. Blocks until one is published."""
        ...
    def close(self) -> None:
        """Close the stream; subsequent ``__next__`` raises
        ``DeckSdkError`` with kind ``stream_closed``."""
        ...

class AuditQuery:
    """Fluent admin-audit query builder.

    Chain the filter methods before calling ``.collect()`` (eager
    list) or ``.stream()`` (sync iterator). Mirrors the substrate's
    ``AuditQuery`` API. Each filter method returns the mutated
    builder so consumers can chain idiomatically.

    Not directly instantiable — obtain one from ``DeckClient.audit()``.
    """

    def recent(self, limit: int) -> "AuditQuery":
        """Limit the query to the most recent ``limit`` records."""
        ...
    def by_operator(self, operator_id: int) -> "AuditQuery":
        """Filter to records committed by ``operator_id``."""
        ...
    def between(self, start_ms: int, end_ms: int) -> "AuditQuery":
        """Filter to records committed in the ``[start_ms, end_ms]``
        millisecond window."""
        ...
    def force_only(self) -> "AuditQuery":
        """Filter to force (break-glass) records only."""
        ...
    def since(self, seq: int) -> "AuditQuery":
        """Filter to records with sequence number >= ``seq``."""
        ...
    def collect(self) -> List[str]:
        """Collect the matching audit records into a list of JSON
        strings. The ``sdk-py`` wrapper parses each entry into a
        native dict."""
        ...
    def stream(self) -> "AuditStream":
        """Return a sync iterator over JSON-encoded audit records."""
        ...

class AuditStream:
    """Admin-audit record stream as a sync Python iterator.

    Each ``__next__`` blocks until the next matching record
    publishes, or raises ``StopIteration`` when the underlying
    stream's substrate runtime shuts down.
    """

    def __iter__(self) -> "AuditStream": ...
    def __next__(self) -> str:
        """Next audit record as a JSON string. Blocks until one is
        published."""
        ...
    def close(self) -> None:
        """Close the stream; subsequent ``__next__`` raises
        ``DeckSdkError`` with kind ``stream_closed``."""
        ...


# =============================================================================
# Dataforts blob capability tags (`blob.rs`). Fixed string literals from the
# core dataforts modules.
# =============================================================================

DATAFORTS_BLOB_TREE_SUPPORTED: str = "dataforts:blob-tree-supported"
"""Capability tag a node advertises when it supports the v0.3
hierarchical-manifest tree path (``BlobRef::Tree``). Compare advertisement
payloads against this string to choose Tree vs downgrading to v0.2
Manifest."""

DATAFORTS_BLOB_CDC_SUPPORTED: str = "dataforts:blob-cdc-supported"
"""Capability tag a node advertises when it supports the v0.3 Phase B
content-defined-chunking store path (``ChunkingStrategy.cdc(...)``).
Independent of the Tree tag — a node can run Phase A (Tree + Fixed)
without Phase B (CDC)."""

DATAFORTS_BLOB_ERASURE_SUPPORTED: str = "dataforts:blob-erasure-supported"
"""Capability tag a node advertises when it supports the v0.3 Phase C
Reed-Solomon erasure-coding store path (``Encoding.reed_solomon(k, m)``).
Independent of Tree/CDC tags; peers without it must downgrade to
``Encoding.replicated()``."""

DATAFORTS_BLOB_BANDWIDTH_CLASS_SUPPORTED: str = "dataforts:blob-bandwidth-class-supported"
"""Capability tag a node advertises when it accepts the v0.3 Phase D
per-stream ``BandwidthClass`` hint. A peer that doesn't advertise it
silently drops the hint and serves every call uniformly."""

# =============================================================================
# Dataforts blob value types (`blob.rs`).
# =============================================================================

class BandwidthClass:
    """Per-stream bandwidth class hint for the v0.3 Phase D blob path.
    Construct via ``foreground()`` / ``background()`` / ``realtime()``."""

    kind: str
    """Discriminant: ``"foreground"``, ``"background"``, or ``"realtime"``."""

    @staticmethod
    def foreground() -> "BandwidthClass":
        """Foreground-class hint."""
        ...

    @staticmethod
    def background() -> "BandwidthClass":
        """Background-class hint."""
        ...

    @staticmethod
    def realtime() -> "BandwidthClass":
        """Realtime-class hint."""
        ...

    def __repr__(self) -> str: ...

class Encoding:
    """Producer-facing encoding-strategy value type. Mirrors the Rust
    ``Encoding`` enum (``Replicated`` vs ``ReedSolomon { k, m }``). Construct
    via ``replicated()`` / ``reed_solomon(k, m)`` / ``default_reed_solomon()``."""

    kind: str
    """Discriminant: ``"replicated"`` or ``"reed_solomon"``."""

    k: Optional[int]
    """RS data shards per stripe — populated iff ``kind == "reed_solomon"``."""

    m: Optional[int]
    """RS parity shards per stripe — populated iff ``kind == "reed_solomon"``."""

    @staticmethod
    def replicated() -> "Encoding":
        """Replication-only encoding. Each chunk stored verbatim; cross-node
        replication provides redundancy."""
        ...

    @staticmethod
    def reed_solomon(k: int, m: int) -> "Encoding":
        """Reed-Solomon erasure encoding: each stripe of ``k`` data chunks
        gets ``m`` parity chunks; stripe survives any ``m`` chunk losses."""
        ...

    @staticmethod
    def default_reed_solomon() -> "Encoding":
        """Production RS defaults: ``(k=10, m=4)``."""
        ...

    def __repr__(self) -> str: ...

class ChunkingStrategy:
    """Producer-facing chunking-strategy value type for the v0.3 Tree store
    path. Construct via ``fixed(size)`` / ``cdc(min, avg, max)`` /
    ``production_cdc()``."""

    kind: str
    """Discriminant: ``"fixed"`` for fixed-size chunks, ``"cdc"`` for
    content-defined chunking."""

    size: Optional[int]
    """Chunk size in bytes — populated iff ``kind == "fixed"``."""

    min: Optional[int]
    """CDC minimum chunk size in bytes — populated iff ``kind == "cdc"``."""

    avg: Optional[int]
    """CDC target average chunk size in bytes — populated iff
    ``kind == "cdc"``."""

    max: Optional[int]
    """CDC maximum chunk size in bytes — populated iff ``kind == "cdc"``."""

    @staticmethod
    def fixed(size: int) -> "ChunkingStrategy":
        """Fixed-size chunks. ``size`` must equal the v0.2-compatible
        ``BLOB_CHUNK_SIZE_BYTES`` (4 MiB) for cluster-wide dedup."""
        ...

    @staticmethod
    def cdc(min: int, avg: int, max: int) -> "ChunkingStrategy":
        """Content-defined chunking (FastCDC). For cluster-wide CDC dedup,
        pass the spec'd production triple — see ``production_cdc()``."""
        ...

    @staticmethod
    def production_cdc() -> "ChunkingStrategy":
        """Production CDC parameters pinned by Phase B of the v0.3 blob plan:
        ``min = 1 MiB``, ``avg = 4 MiB``, ``max = 16 MiB``."""
        ...

    def __repr__(self) -> str: ...

# ---------------------------------------------------------------------------
# Capability sensing (SENSING_OLB_COMPLETION_PLAN B1; `org` feature)
# ---------------------------------------------------------------------------

class SensingError(Exception):
    """A capability-sensing refusal. ``str(e)`` is the Rust SDK's
    ``sensing:<kind>: <message>`` wire string; ``sensing_error_class(str(e))``
    returns Rust's classification of it."""

class ReadinessProvider:
    """An owning handle on one value-backed readiness registration."""

    def set(
        self,
        state: str,
        estimated_start_ms: Optional[float] = None,
        reason: Optional[int] = None,
    ) -> bool: ...
    def get(self) -> dict: ...
    def close(self) -> bool: ...
    @property
    def closed(self) -> bool: ...
    @property
    def capability(self) -> str: ...

class SensingSnapshot:
    """One immutable capture of an authorized population's readiness."""

    @property
    def capability(self) -> str: ...
    @property
    def providers(self) -> list[dict]: ...
    @property
    def ranked(self) -> list[int]: ...
    @property
    def preferred(self) -> Optional[int]: ...
    @property
    def coalesced(self) -> bool: ...

class SensingWatch:
    """An owning observation of one capability's authorized exact-provider
    readiness. ``changed`` blocks with the GIL released, returns False on
    timeout (consuming no edge), and raises ``SensingError`` when the watch is
    closed, including by ``close()`` from another thread."""

    def snapshot(self) -> SensingSnapshot: ...
    def changed(self, timeout_ms: Optional[float] = None) -> bool: ...
    def close(self) -> bool: ...
    @property
    def closed(self) -> bool: ...
    @property
    def capability(self) -> str: ...

def sensing_error_class(wire: str) -> Optional[dict]: ...
def sensing_provide(
    mesh: Any,
    capability: str,
    state: str,
    estimated_start_ms: Optional[float] = None,
    reason: Optional[int] = None,
) -> ReadinessProvider: ...
def sensing_watch(
    mesh: Any,
    capability: str,
    within_ms: Optional[float] = None,
    start_within_ms: Optional[float] = None,
    coalesced: Optional[Union[Literal["best"], int]] = None,
) -> SensingWatch: ...
