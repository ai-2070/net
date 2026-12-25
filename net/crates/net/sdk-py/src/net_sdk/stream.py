"""Streaming event consumption — generators and async generators."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import AsyncIterator, Callable, Generic, Iterator, Optional, TypeVar

from net import Net, StoredEvent

T = TypeVar("T")

DEFAULT_LIMIT = 100
# Starting backoff for idle polls and the inter-poll wait on
# partial-batch responses. `0.001` (1 ms) had us re-issue an FFI poll
# hundreds of times per second on a near-drained stream that returns
# 1-2 events per call; `0.005` (5 ms) keeps us at a 200/s ceiling on
# that path while still feeling instant. Saturated streams (full
# `limit` batches) skip the sleep entirely and continue to drain at
# full speed.
DEFAULT_POLL_INTERVAL = 0.005  # 5ms
DEFAULT_MAX_BACKOFF = 0.1  # 100ms


@dataclass
class SubscribeOpts:
    """Options for subscribing to events."""

    limit: int = DEFAULT_LIMIT
    filter: Optional[str] = None
    ordering: Optional[str] = None
    poll_interval: float = DEFAULT_POLL_INTERVAL
    max_backoff: float = DEFAULT_MAX_BACKOFF
    timeout: Optional[float] = None


class EventStream:
    """
    A polled event stream — supports both synchronous and asynchronous
    iteration over the same instance API.

    Polls the bus with adaptive backoff — tight loop when events flow
    in saturated batches, exponential backoff when idle, and a small
    inter-poll sleep on partial-batch (drained) responses to avoid
    spamming FFI calls on trickle workloads. An idle wait ends as soon as
    events arrive, so the first event after a quiet spell is not held back
    by the backoff.

    Sync example:
        >>> for event in node.subscribe(limit=100):
        ...     print(event.raw)

    Async example:
        >>> async for event in node.subscribe(limit=100):
        ...     print(event.raw)

    Pick one mode per stream instance — interleaving sync and async
    iteration on the same instance is undefined.
    """

    def __init__(self, bus: Net, opts: Optional[SubscribeOpts] = None) -> None:
        self._bus = bus
        self._opts = opts or SubscribeOpts()
        self._cursor: Optional[str] = None
        self._stopped = False

    def stop(self) -> None:
        """Stop the stream.

        Takes effect at once: no event is yielded after ``stop()``, neither
        the rest of a batch already fetched nor the response of a poll in
        flight. Neither is lost: the stream adopts a batch's cursor only as
        it yields that batch's last event, so a stop (or a ``break``) before
        then leaves the cursor at the start of the batch, and iterating the
        stream again re-delivers the whole batch, the events already yielded
        included. Delivery across a stop is at-least-once, never lossy.
        """
        self._stopped = True

    def _adopt_cursor(self, response) -> None:
        # Adopt the core's cursor on EVERY poll: a filtered poll whose
        # whole window was filtered out still advances ``next_id`` past it
        # (and sets ``has_more``). Dropping it re-read the same window
        # forever (SDK audit 2026-10-11). ``None`` keeps the cursor.
        if response.next_id is not None:
            self._cursor = response.next_id

    def _arrival_mark(self) -> Optional[str]:
        # ``None`` for a binding without ``wait_for_arrivals`` (an older
        # native module, or a test double): the stream then sleeps its
        # backoff as before.
        mark = getattr(self._bus, "arrival_mark", None)
        if mark is None or not hasattr(self._bus, "wait_for_arrivals"):
            return None
        return mark()

    def _idle(self, mark: Optional[str], seconds: float) -> None:
        # Wait ``seconds``, or less if events arrive since ``mark``
        # (perf audit 86). The binding releases the GIL while it waits.
        if mark is None:
            time.sleep(seconds)
        else:
            self._bus.wait_for_arrivals(mark, seconds)

    async def _idle_async(self, mark: Optional[str], seconds: float) -> None:
        # ``_idle`` without holding a thread: the threads of the default pool
        # are few, and the polls and the application's own ``to_thread``
        # calls need them (failure-mode audit issue 135).
        if mark is None:
            await asyncio.sleep(seconds)
            return
        wait = getattr(self._bus, "wait_for_arrivals_async", None)
        if wait is None:
            await asyncio.to_thread(self._idle, mark, seconds)
        else:
            await wait(mark, seconds)

    def _poll(self):
        return self._bus.poll(
            limit=self._opts.limit,
            cursor=self._cursor,
            filter=self._opts.filter,
            ordering=self._opts.ordering,
        )

    def __iter__(self) -> Iterator[StoredEvent]:
        # Clamp the user-provided knobs to non-negative locals once,
        # so every `time.sleep` site below is safe regardless of what
        # the caller put in `SubscribeOpts`. `time.sleep` raises
        # `ValueError` on negative input; clamping at the boundary
        # keeps the loop correct against misconfiguration.
        poll_interval = max(0.0, self._opts.poll_interval)
        max_backoff = max(0.0, self._opts.max_backoff)
        backoff = poll_interval
        start = time.monotonic()

        while not self._stopped:
            if self._opts.timeout is not None:
                elapsed = time.monotonic() - start
                if elapsed >= self._opts.timeout:
                    return

            # Read before the poll, so events that arrive while it is in
            # flight end the idle wait after it at once.
            mark = self._arrival_mark()
            response = self._poll()
            # A stop that landed during the poll drops its response
            # (bug audit 2026-11-14 SDK-02).
            if self._stopped:
                return

            # A batch's cursor is adopted as its LAST event is yielded, not
            # before its first: a stop or ``break`` mid-batch must not move
            # the cursor past events never yielded (code review on PR
            # #1599). The events already yielded come again on the next
            # iteration; none is skipped.
            if len(response) == 0:
                self._adopt_cursor(response)

            if len(response) > 0:
                backoff = poll_interval

                last = len(response) - 1
                for i, event in enumerate(response):
                    # Checked before every yield: a stop between two
                    # events of one batch ends the stream there.
                    if self._stopped:
                        return
                    if i == last:
                        self._adopt_cursor(response)
                    yield event

                # Partial-batch sleep: a poll that returned fewer than
                # `limit` events has drained (or nearly drained) the
                # bus; re-issuing immediately would just spam FFI
                # calls for trickle streams. A full-batch response
                # means more events are queued, so we skip the sleep
                # and loop tight to keep up.
                if len(response) < self._opts.limit:
                    time.sleep(poll_interval)
            elif response.has_more:
                # All fetched events were filtered out; keep paging forward.
                backoff = poll_interval
            else:
                # Exponential backoff when idle, cut short by any arrival.
                self._idle(mark, backoff)
                backoff = min(backoff * 2, max_backoff)

    async def __aiter__(self) -> AsyncIterator[StoredEvent]:
        # Same clamp rationale as `__iter__`. `asyncio.sleep` raises
        # `ValueError` on negative input.
        poll_interval = max(0.0, self._opts.poll_interval)
        max_backoff = max(0.0, self._opts.max_backoff)
        backoff = poll_interval
        start = time.monotonic()

        while not self._stopped:
            if self._opts.timeout is not None:
                elapsed = time.monotonic() - start
                if elapsed >= self._opts.timeout:
                    return

            # Off the event loop: a poll is a synchronous native call (a
            # network round trip on Redis / JetStream), and running it on
            # the loop stalled every other task for its duration (SDK
            # audit 2026-10-11).
            mark = self._arrival_mark()
            response = await asyncio.to_thread(self._poll)
            # A stop that landed during the poll drops its response
            # (bug audit 2026-11-14 SDK-02).
            if self._stopped:
                return

            # A batch's cursor is adopted as its LAST event is yielded, not
            # before its first: a stop or ``break`` mid-batch must not move
            # the cursor past events never yielded (code review on PR
            # #1599). The events already yielded come again on the next
            # iteration; none is skipped.
            if len(response) == 0:
                self._adopt_cursor(response)

            if len(response) > 0:
                backoff = poll_interval

                last = len(response) - 1
                for i, event in enumerate(response):
                    # Checked before every yield: a stop between two
                    # events of one batch ends the stream there.
                    if self._stopped:
                        return
                    if i == last:
                        self._adopt_cursor(response)
                    yield event

                if len(response) < self._opts.limit:
                    await asyncio.sleep(poll_interval)
            elif response.has_more:
                # All fetched events were filtered out; keep paging forward.
                # Yield to the loop so a long filtered run stays cooperative.
                backoff = poll_interval
                await asyncio.sleep(0)
            else:
                # Exponential backoff when idle, cut short by any arrival.
                await self._idle_async(mark, backoff)
                backoff = min(backoff * 2, max_backoff)


class TypedEventStream(Generic[T]):
    """
    A typed event stream that deserializes events. Supports both sync
    and async iteration; same constraints as `EventStream`.

    Example:
        >>> for reading in node.subscribe_typed(model=TemperatureReading):
        ...     print(f'{reading.sensor_id}: {reading.celsius}°C')
    """

    def __init__(
        self,
        bus: Net,
        parse: Callable[[str], T],
        opts: Optional[SubscribeOpts] = None,
    ) -> None:
        self._inner = EventStream(bus, opts)
        self._parse = parse

    def stop(self) -> None:
        """Stop the stream."""
        self._inner.stop()

    def __iter__(self) -> Iterator[T]:
        for event in self._inner:
            yield self._parse(event.raw)

    async def __aiter__(self) -> AsyncIterator[T]:
        async for event in self._inner:
            yield self._parse(event.raw)
