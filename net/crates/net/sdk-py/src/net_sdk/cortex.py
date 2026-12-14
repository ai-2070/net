"""CortEX wrapper — folded queryable state over RedEX logs.

Sits on top of the PyO3 binding at ``net._net``. Adds:

- Re-exports of :class:`TasksAdapter`, :class:`MemoriesAdapter`,
  :class:`Task`, :class:`Memory`, the watch iterators, and
  :class:`CortexError`.
- :class:`TaskStatus` literal alias matching the substrate-side enum.
- :func:`tasks_cm` / :func:`memories_cm` context-manager helpers
  around the open/close lifecycle so callers can pair the adapter
  with a ``with`` block.

Example::

    import net_sdk.cortex as cortex
    import net_sdk.redex as redex

    r = redex.Redex(persistent_dir="/var/lib/net/redex")
    with cortex.tasks_cm(r, origin_hash=0xDEADBEEF, persistent=True) as tasks:
        seq = tasks.create(1, "first", 1_000_000_000)
        tasks.wait_for_token(tasks.token(seq), deadline_ms=250)
        for snap in tasks.watch():
            ...
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator, Literal

try:
    from net import (  # type: ignore[attr-defined]
        CortexError,
        MemoriesAdapter,
        Memory,
        MemoryWatchIter,
        Redex,
        Task,
        TasksAdapter,
        TaskWatchIter,
        WorkflowAdapter,
        WorkflowStatusCounts,
        WorkflowTaskState,
        ShardGroup,
        JoinResult,
        TriggerEngine,
        TriggerAction,
    )
except ImportError as e:  # pragma: no cover
    raise ImportError(
        "CortEX SDK symbols not present in `net._net`. Rebuild the wheel "
        "with `--features cortex`, e.g. `maturin develop --features cortex`."
    ) from e


# Substrate-side `TaskStatus` enum, mirrored as a typed literal so
# editors flag invalid string filters at lint time.
TaskStatus = Literal["pending", "completed"]

# Workflow task-lifecycle status — distinct from the cortex tasks-model
# `TaskStatus` above (the `WorkflowAdapter` state machine).
WorkflowTaskStatus = Literal[
    "submitted", "running", "waiting", "blocked", "done", "failed"
]


__all__ = [
    "CortexError",
    "MemoriesAdapter",
    "Memory",
    "MemoryWatchIter",
    "Task",
    "TaskStatus",
    "TasksAdapter",
    "TaskWatchIter",
    "WorkflowAdapter",
    "WorkflowStatusCounts",
    "WorkflowTaskState",
    "WorkflowTaskStatus",
    "ShardGroup",
    "JoinResult",
    "TriggerEngine",
    "TriggerAction",
    "tasks_cm",
    "memories_cm",
]


# Declarative views. Imported separately so a wheel built before the
# view landed still gives the rest of this module.
try:
    from net import ViewAdapter, ViewWatchIter  # type: ignore[attr-defined]
except ImportError:  # pragma: no cover
    pass
else:
    __all__ += ["ViewAdapter", "ViewWatchIter", "view_cm"]

    @contextmanager
    def view_cm(
        redex: Redex,
        channel: str,
        *,
        origin_hash: int,
        config: Any,
        **options: Any,
    ) -> Iterator[ViewAdapter]:
        """Open a :class:`ViewAdapter` and close it on scope exit.

        ``config`` is the view description: a dict or JSON text.
        ``options`` are forwarded to ``ViewAdapter.open`` (today only
        ``persistent``)::

            with view_cm(redex, "app/orders", origin_hash=me, config={
                "key": "/order",
                "fields": {"total": {"op": "sum", "path": "/amount"}},
            }) as orders:
                seq = orders.ingest({"order": "o1", "amount": 40})
                orders.wait_for_token(orders.token(seq))
                orders.get("o1")  # {'total': 40}
        """
        adapter = ViewAdapter.open(redex, channel, origin_hash, config, **options)
        try:
            yield adapter
        finally:
            try:
                adapter.close()
            except CortexError:
                pass


@contextmanager
def tasks_cm(
    redex: Redex, *, origin_hash: int, **config: Any
) -> Iterator[TasksAdapter]:
    """Open a TasksAdapter and close it on scope exit. ``config`` kwargs
    are forwarded to ``TasksAdapter.open`` (today only ``persistent``).
    The channel is fixed (``cortex/tasks``), so there is no ``channel``
    argument: the native ``open`` has none, and passing one raised
    ``TypeError``."""
    adapter = TasksAdapter.open(redex, origin_hash=origin_hash, **config)
    try:
        yield adapter
    finally:
        try:
            adapter.close()
        except CortexError:
            pass


@contextmanager
def memories_cm(
    redex: Redex, *, origin_hash: int, **config: Any
) -> Iterator[MemoriesAdapter]:
    """Open a MemoriesAdapter and close it on scope exit. Same shape
    as :func:`tasks_cm`; the channel is fixed (``cortex/memories``)."""
    adapter = MemoriesAdapter.open(redex, origin_hash=origin_hash, **config)
    try:
        yield adapter
    finally:
        try:
            adapter.close()
        except CortexError:
            pass
