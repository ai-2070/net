"""``Net.wait_for_arrivals`` ends early when the bus dispatches a batch, and
times out when nothing arrives (perf audit 86).

``net_sdk.EventStream`` uses it in place of its idle sleep, so the first
event after a quiet spell is not held back by the backoff.
"""

from __future__ import annotations

import asyncio
import threading
import time

import pytest

net = pytest.importorskip("net", reason="net wheel not built")


def test_a_dispatched_batch_ends_the_wait() -> None:
    bus = net.Net(num_shards=1)
    try:
        mark = bus.arrival_mark()
        threading.Timer(0.1, lambda: bus.ingest_raw('{"n": 1}')).start()
        started = time.monotonic()
        assert bus.wait_for_arrivals(mark, 10.0) is True
        assert time.monotonic() - started < 5.0, "woken by the dispatch, not the timeout"
    finally:
        bus.shutdown()


def test_a_wait_with_nothing_arriving_times_out() -> None:
    bus = net.Net(num_shards=1)
    try:
        started = time.monotonic()
        assert bus.wait_for_arrivals(bus.arrival_mark(), 0.05) is False
        assert time.monotonic() - started >= 0.04
        # Negative and NaN timeouts clamp to zero rather than raise.
        assert bus.wait_for_arrivals(bus.arrival_mark(), -1.0) is False
        assert bus.wait_for_arrivals(bus.arrival_mark(), float("nan")) is False
    finally:
        bus.shutdown()


def test_a_mark_from_elsewhere_is_refused() -> None:
    bus = net.Net(num_shards=1)
    try:
        with pytest.raises(ValueError):
            bus.wait_for_arrivals("not a mark", 0.0)
    finally:
        bus.shutdown()


def test_the_awaitable_wait_ends_on_a_batch_and_on_the_timeout() -> None:
    bus = net.Net(num_shards=1)

    async def run() -> None:
        mark = bus.arrival_mark()
        asyncio.get_running_loop().call_later(0.1, bus.ingest_raw, '{"n": 1}')
        started = time.monotonic()
        assert await bus.wait_for_arrivals_async(mark, 10.0) is True
        assert time.monotonic() - started < 5.0, "woken by the dispatch, not the timeout"
        assert await bus.wait_for_arrivals_async(bus.arrival_mark(), 0.05) is False
        assert await bus.wait_for_arrivals_async(bus.arrival_mark(), float("nan")) is False
        with pytest.raises(ValueError):
            await bus.wait_for_arrivals_async("not a mark", 0.0)

    try:
        asyncio.run(run())
    finally:
        bus.shutdown()


def test_awaitable_waits_hold_no_pool_threads() -> None:
    """Failure-mode audit issue 135: far more waits than the default thread
    pool has threads leave ``asyncio.to_thread`` free, and can be cancelled."""
    bus = net.Net(num_shards=1)

    async def run() -> None:
        mark = bus.arrival_mark()
        waits = [asyncio.ensure_future(bus.wait_for_arrivals_async(mark, 30.0)) for _ in range(200)]
        await asyncio.sleep(0.05)
        started = time.monotonic()
        await asyncio.to_thread(lambda: None)
        assert time.monotonic() - started < 5.0
        for wait in waits:
            wait.cancel()
        done = await asyncio.gather(*waits, return_exceptions=True)
        assert all(isinstance(r, asyncio.CancelledError) for r in done)

    try:
        asyncio.run(run())
    finally:
        bus.shutdown()
