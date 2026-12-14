"""Regression: a filtered subscription must advance past filtered windows.

SDK audit 2026-10-11. When every event a poll fetched was filtered out, the
core still returns a ``next_id`` past that window (and ``has_more=True``).
`EventStream` only adopted ``next_id`` when events came back, so it re-read
the same window forever and a filtered subscription behind a run of
non-matching events never delivered. `TypedChannel.subscribe` always
filters, so a quiet channel on a busy bus was silent.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import List, Optional

from net_sdk.stream import EventStream, SubscribeOpts


@dataclass
class _Resp:
    events: List[str]
    next_id: Optional[str]
    has_more: bool

    def __len__(self) -> int:
        return len(self.events)

    def __iter__(self):
        return iter(self.events)


@dataclass
class _FilteringBus:
    """Three windows of non-matching events, then one match."""

    calls: List[Optional[str]] = field(default_factory=list)

    def poll(self, limit, cursor, filter, ordering):  # noqa: A002 - mirrors the native kwarg
        self.calls.append(cursor)
        if len(self.calls) > 20:
            raise AssertionError(f"stream is stuck re-polling: {self.calls}")
        step = {None: 0, "c1": 1, "c2": 2}.get(cursor)
        if step is None:
            return _Resp(["match"], "c4", False)
        return _Resp([], f"c{step + 1}", True)


def _opts() -> SubscribeOpts:
    return SubscribeOpts(limit=10, filter='{"x":1}', poll_interval=0.0, max_backoff=0.0)


def test_sync_iter_advances_past_filtered_windows() -> None:
    bus = _FilteringBus()
    stream = EventStream(bus, _opts())  # type: ignore[arg-type]
    first = next(iter(stream))
    assert first == "match"
    assert bus.calls == [None, "c1", "c2", "c3"]


def test_async_iter_advances_past_filtered_windows() -> None:
    bus = _FilteringBus()
    stream = EventStream(bus, _opts())  # type: ignore[arg-type]

    async def first():
        async for ev in stream:
            return ev

    assert asyncio.run(first()) == "match"
    assert bus.calls == [None, "c1", "c2", "c3"]


def test_a_stalled_poll_keeps_the_cursor() -> None:
    """``next_id=None`` must not reset pagination to the start."""

    class _Bus:
        def __init__(self) -> None:
            self.calls: List[Optional[str]] = []

        def poll(self, limit, cursor, filter, ordering):  # noqa: A002
            self.calls.append(cursor)
            if len(self.calls) == 1:
                return _Resp(["a"], "k1", False)
            if len(self.calls) == 2:
                return _Resp([], None, False)
            return _Resp(["b"], "k2", False)

    bus = _Bus()
    it = iter(EventStream(bus, _opts()))  # type: ignore[arg-type]
    assert next(it) == "a"
    assert next(it) == "b"
    assert bus.calls == [None, "k1", "k1"]


# Bug audit 2026-11-14 SDK-02: ``stop()`` was checked only before a poll,
# so the rest of a fetched batch, and the whole response of a poll in
# flight, still came out after it.


@dataclass
class _BatchBus:
    calls: int = 0

    def poll(self, limit, cursor, filter, ordering):  # noqa: A002
        self.calls += 1
        return _Resp(["a", "b", "c"], "k1", False)


def test_sync_iter_yields_nothing_more_of_a_batch_after_stop() -> None:
    bus = _BatchBus()
    stream = EventStream(bus, _opts())  # type: ignore[arg-type]
    it = iter(stream)
    assert next(it) == "a"
    stream.stop()
    assert list(it) == []
    assert bus.calls == 1


def test_async_iter_yields_nothing_more_of_a_batch_after_stop() -> None:
    async def run() -> list:
        bus = _BatchBus()
        stream = EventStream(bus, _opts())  # type: ignore[arg-type]
        it = stream.__aiter__()
        assert await it.__anext__() == "a"
        stream.stop()
        return [e async for e in it]

    assert asyncio.run(run()) == []


def test_async_iter_drops_the_response_of_a_poll_in_flight_at_stop() -> None:
    import threading

    gate = threading.Event()

    class _SlowBus:
        def poll(self, limit, cursor, filter, ordering):  # noqa: A002
            gate.wait(5)
            return _Resp(["late"], "k1", False)

    async def run() -> list:
        stream = EventStream(_SlowBus(), _opts())  # type: ignore[arg-type]
        it = stream.__aiter__()
        pending = asyncio.ensure_future(it.__anext__())
        await asyncio.sleep(0.05)
        stream.stop()
        gate.set()
        try:
            return [await pending]
        except StopAsyncIteration:
            return []

    assert asyncio.run(run()) == []


# Code review on PR #1599: the batch's cursor was adopted before its first
# event was yielded, so a stop (or a ``break``) mid-batch moved it past
# events the stream never yielded; they were lost to the next iteration.
# The cursor now moves as the batch's LAST event is yielded.


@dataclass
class _OneBatchBus:
    calls: List[Optional[str]] = field(default_factory=list)

    def poll(self, limit, cursor, filter, ordering):  # noqa: A002
        self.calls.append(cursor)
        if cursor is None:
            return _Resp(["a", "b", "c"], "k1", False)
        return _Resp(["d"], "k2", False)


def test_a_break_mid_batch_loses_none_of_it() -> None:
    import itertools

    bus = _OneBatchBus()
    stream = EventStream(bus, _opts())  # type: ignore[arg-type]
    it = iter(stream)
    assert next(it) == "a"
    it.close()  # what a ``break`` does
    assert list(itertools.islice(iter(stream), 4)) == ["a", "b", "c", "d"]
    assert bus.calls == [None, None, "k1"]


def test_a_stop_mid_batch_keeps_the_cursor_at_the_batch() -> None:
    for run in ("sync", "async"):
        bus = _OneBatchBus()
        stream = EventStream(bus, _opts())  # type: ignore[arg-type]
        if run == "sync":
            it = iter(stream)
            assert next(it) == "a"
            stream.stop()
            assert list(it) == []
        else:

            async def drive() -> list:
                ait = stream.__aiter__()
                assert await ait.__anext__() == "a"
                stream.stop()
                return [e async for e in ait]

            assert asyncio.run(drive()) == []
        assert stream._cursor is None, run


def test_the_cursor_moves_with_the_last_event_of_a_batch() -> None:
    bus = _OneBatchBus()
    stream = EventStream(bus, _opts())  # type: ignore[arg-type]
    it = iter(stream)
    assert [next(it), next(it)] == ["a", "b"]
    assert stream._cursor is None
    assert next(it) == "c"
    assert stream._cursor == "k1"
