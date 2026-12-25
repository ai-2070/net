"""An idle ``EventStream`` waits through the binding's ``wait_for_arrivals``
with its backoff as the timeout, so an arrival ends the wait early, and it
falls back to sleeping on a binding without it (perf audit 86).
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

from net_sdk.stream import EventStream, SubscribeOpts


@dataclass
class _Resp:
    events: List[str]
    next_id: Optional[str] = None
    has_more: bool = False

    def __len__(self) -> int:
        return len(self.events)

    def __iter__(self):
        return iter(self.events)


@dataclass
class _ArrivingBus:
    """Empty once, then one event; ``wait_for_arrivals`` returns at once, as
    it does when an event arrives."""

    polls: int = 0
    waits: List[Tuple[str, float]] = field(default_factory=list)

    def arrival_mark(self) -> str:
        return f"m{self.polls}"

    def wait_for_arrivals(self, mark: str, timeout: float) -> bool:
        self.waits.append((mark, timeout))
        return True

    def poll(self, limit, cursor, filter, ordering):  # noqa: A002 - mirrors the native kwarg
        self.polls += 1
        return _Resp([]) if self.polls == 1 else _Resp(["event"])


def _opts() -> SubscribeOpts:
    # A backoff long enough that sleeping it would fail the time bounds below.
    return SubscribeOpts(limit=10, poll_interval=5.0, max_backoff=5.0)


def test_sync_idle_waits_for_arrivals_instead_of_sleeping() -> None:
    bus = _ArrivingBus()
    started = time.monotonic()
    assert next(iter(EventStream(bus, _opts()))) == "event"  # type: ignore[arg-type]
    assert time.monotonic() - started < 2.0
    # The mark read before the empty poll, and the backoff as the timeout.
    assert bus.waits == [("m0", 5.0)]


def test_async_idle_waits_for_arrivals_instead_of_sleeping() -> None:
    bus = _ArrivingBus()
    stream = EventStream(bus, _opts())  # type: ignore[arg-type]

    async def first():
        async for ev in stream:
            return ev

    started = time.monotonic()
    assert asyncio.run(first()) == "event"
    assert time.monotonic() - started < 2.0
    assert bus.waits == [("m0", 5.0)]


def test_idle_async_subscribers_hold_no_threads() -> None:
    """Failure-mode audit issue 135: with an awaitable wait, idle subscribers
    leave the default thread pool to others."""

    class _IdleBus:
        waiting = 0

        def arrival_mark(self) -> str:
            return "m"

        def wait_for_arrivals(self, mark: str, timeout: float) -> bool:
            raise AssertionError("the awaitable wait is preferred")

        async def wait_for_arrivals_async(self, mark: str, timeout: float) -> bool:
            self.waiting += 1
            await asyncio.sleep(timeout)
            return False

        def poll(self, limit, cursor, filter, ordering):  # noqa: A002
            return _Resp([])

    async def run() -> None:
        bus = _IdleBus()

        async def consume() -> None:
            async for _ in EventStream(bus, _opts()):  # type: ignore[arg-type]
                pass

        # More than the default pool has threads.
        tasks = [asyncio.create_task(consume()) for _ in range(64)]
        while bus.waiting < len(tasks):
            await asyncio.sleep(0.005)
        started = time.monotonic()
        await asyncio.to_thread(lambda: None)
        assert time.monotonic() - started < 2.0
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(asyncio.wait_for(run(), 20))


def test_a_binding_without_the_wait_still_sleeps() -> None:
    class _OldBus:
        polls = 0

        def poll(self, limit, cursor, filter, ordering):  # noqa: A002
            self.polls += 1
            return _Resp([]) if self.polls == 1 else _Resp(["event"])

    opts = SubscribeOpts(limit=10, poll_interval=0.05, max_backoff=0.05)
    assert next(iter(EventStream(_OldBus(), opts))) == "event"  # type: ignore[arg-type]
