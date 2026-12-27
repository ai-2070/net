"""Exclusive island claims over real nodes, through ``net_sdk``: a host that
decides alone, and two nodes that want its island.

The host has just started, so it votes for nobody during the first 30 s, and a
loss takes up to 20 s to show. One test goes through it all, so that the waits,
which are real, are waited out once: about a minute.
"""

from __future__ import annotations

import asyncio
import gc
import importlib
import importlib.util
import sys
import threading
import time
from pathlib import Path

import pytest

pytest.importorskip("net._net")

SDK_SRC = Path(__file__).resolve().parents[3] / "sdk-py" / "src"
PSK = "5f" * 32
ISLAND = 0xE8
TAGS = ["gpu:h100"]


def _sdk(module: str):
    # Fall back to the checkout only when `net_sdk` is not installed at all.
    if importlib.util.find_spec("net_sdk") is None:
        sys.path.insert(0, str(SDK_SRC))
    return importlib.import_module(module)


def _publish(host, island: int = ISLAND) -> None:
    host.announce_capabilities({"tags": TAGS})
    host.publish_island_topology(island, [0], [], 0.1, 800)


def _claim(node, seconds: float):
    """Claim until it succeeds."""
    sdk = _sdk("net_sdk")
    deadline = time.monotonic() + seconds
    while True:
        try:
            claim = node.claim_island_exclusive(TAGS)
        except sdk.TooFewVotersError:
            claim = None
        if claim is not None:
            return claim
        assert time.monotonic() < deadline, "no claim in time"
        time.sleep(0.05)


def test_island_voters_are_taken(next_port) -> None:
    sdk = _sdk("net_sdk")
    node = sdk.MeshNode(next_port(), PSK, island_voters=[1, 2**64 - 1])
    node.shutdown()
    with pytest.raises((OverflowError, TypeError)):
        sdk.MeshNode(next_port(), PSK, island_voters=[2**64])


@pytest.mark.timeout(180)
def test_exclusive_claims(next_port) -> None:
    sdk = _sdk("net_sdk")
    host, a, b = (sdk.MeshNode(next_port(), PSK) for _ in range(3))
    publishing = threading.Event()

    def publisher() -> None:
        while not publishing.wait(1):
            _publish(host)

    thread = threading.Thread(target=publisher, daemon=True)
    try:
        for node in (a, b):
            accept = threading.Thread(target=host.accept, args=(node.node_id,))
            accept.start()
            time.sleep(0.05)
            node.connect(host.local_addr, host.public_key, host.node_id)
            accept.join(10)
        for node in (host, a, b):
            node.start()
        for node in (a, b):
            node.announce_capabilities({"tags": []})
        _publish(host)
        thread.start()
        deadline = time.monotonic() + 20
        while any(node.match_islands(TAGS) != [ISLAND] for node in (a, b)):
            assert time.monotonic() < deadline, "both see the island"
            time.sleep(0.05)

        with pytest.raises(sdk.TooFewVotersError):
            a.claim_island_exclusive(TAGS)
        _claim(a, 45).release()

        _one_of_two_wins(a, b)
        _a_with_block_and_a_second_release(sdk, a, b)
        _a_forgotten_claim(a, b)
        asyncio.run(_under_asyncio(sdk, a, b))

        # Last: it takes the host away.
        held = _claim(a, 10)
        publishing.set()
        thread.join()
        host.shutdown()
        _the_loss_is_told(sdk, held)
        _a_claim_outlives_its_node(sdk, b)
    finally:
        publishing.set()
        for node in (host, a, b):
            node.shutdown()


def _one_of_two_wins(a, b) -> None:
    token = 0
    for _ in range(5):
        winner = None
        while winner is None:
            claims = [None, None]

            def claim(i, node) -> None:
                claims[i] = node.claim_island_exclusive(TAGS)

            threads = [
                threading.Thread(target=claim, args=(i, n)) for i, n in enumerate((a, b))
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            assert None in claims, "two holders"
            winner = claims[0] or claims[1]
        assert winner.island == ISLAND
        assert winner.fencing_token > max(token, 2**53)
        token = winner.fencing_token
        assert a.claim_island_exclusive(TAGS) is None
        assert b.claim_island_exclusive(TAGS) is None
        winner.release()


def _a_with_block_and_a_second_release(sdk, a, b) -> None:
    with _claim(a, 10) as held:
        held.check()
        assert held.wait_lost(0.05) is False
        woken = []
        waiter = threading.Thread(target=lambda: woken.append(held.wait_lost()))
        waiter.start()
        # The waiter does not hold the GIL: this thread goes on.
        time.sleep(0.05)
    waiter.join(5)
    assert woken == [True]
    held.release()
    with pytest.raises(sdk.ClaimLostError) as lost:
        held.check()
    assert (lost.value.island, lost.value.reason) == (ISLAND, "released")
    with pytest.raises(ZeroDivisionError):
        with _claim(b, 10):
            1 / 0


def _a_forgotten_claim(a, b) -> None:
    claim = _claim(a, 10)
    with pytest.warns(ResourceWarning, match="0xe8"):
        del claim
        gc.collect()
    _claim(b, 10).release()


async def _under_asyncio(sdk, a, b) -> None:
    a, b = sdk.AsyncMeshNode.from_node(a), sdk.AsyncMeshNode.from_node(b)

    async def claim(node):
        async with asyncio.timeout(10) if hasattr(asyncio, "timeout") else _Forever():
            while True:
                held = await node.claim_island_exclusive(TAGS)
                if held is not None:
                    return held
                await asyncio.sleep(0.05)

    async with await claim(a) as held:

        async def job() -> int:
            await asyncio.sleep(0.05)
            return 7

        assert await held.run(job()) == 7

        async def fails() -> None:
            raise ValueError("mine")

        with pytest.raises(ValueError, match="mine"):
            await held.run(fails())
        held.check()

        # The job is cancelled when the claim is gone, and with the caller.
        ended = []

        async def endless() -> None:
            try:
                await asyncio.sleep(3600)
            finally:
                ended.append(True)

        running = asyncio.ensure_future(held.run(endless()))
        await asyncio.sleep(0.2)
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running
        assert ended == [True]
        running = asyncio.ensure_future(held.run(endless()))
        await asyncio.sleep(0.2)
        held.release()
        with pytest.raises(sdk.ClaimLostError):
            await running
        assert ended == [True, True]
        with pytest.raises(sdk.ClaimLostError):
            await held.run(endless())

    # A cancelled call leaves nothing claimed.
    for delay in (0, 0.001, 0.005):
        claiming = asyncio.ensure_future(a.claim_island_exclusive(TAGS))
        await asyncio.sleep(delay)
        claiming.cancel()
        await asyncio.gather(claiming, return_exceptions=True)
        if not claiming.cancelled() and claiming.result() is not None:
            claiming.result().release()
        del claiming
        (await claim(b)).release()


class _Forever:
    """`asyncio.timeout` is from Python 3.11."""

    async def __aenter__(self) -> None: ...

    async def __aexit__(self, *_: object) -> None: ...


def _the_loss_is_told(sdk, held) -> None:
    started = time.monotonic()
    with pytest.raises(sdk.ClaimLostError) as lost:
        with held:
            assert held.wait_lost(25) is True
            assert time.monotonic() - started < 23
    assert lost.value.reason == "no_majority"


def _a_claim_outlives_its_node(sdk, node) -> None:
    # An island of its own: nobody else decides about it.
    _publish(node, ISLAND + 1)
    held = _claim(node, 45)
    node.shutdown()
    assert held.wait_lost(15) is True
    with pytest.raises(sdk.ClaimLostError) as lost:
        held.release()
    assert lost.value.reason == "shutdown"
    with pytest.raises(RuntimeError, match="shut down"):
        node.claim_island_exclusive(TAGS)
