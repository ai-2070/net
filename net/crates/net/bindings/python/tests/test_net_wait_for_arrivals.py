"""``Net.wait_for_arrivals`` ends early when the bus dispatches a batch, and
times out when nothing arrives (perf audit 86).

``net_sdk.EventStream`` uses it in place of its idle sleep, so the first
event after a quiet spell is not held back by the backoff.
"""

from __future__ import annotations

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
