"""Exclusive island claims: hold an island that no other node holds, for work
that must not run twice. See :meth:`net_sdk.MeshNode.claim_island_exclusive`.
"""

from __future__ import annotations

import asyncio
import warnings
from typing import Any, Coroutine, Optional, TypeVar

from net import ClaimLostError, TooFewVotersError  # type: ignore[attr-defined]

__all__ = ["ClaimLostError", "ExclusiveIsland", "TooFewVotersError"]

T = TypeVar("T")

#: How often a running coroutine's claim is asked whether it was lost, in
#: seconds. Asking does not wait, so no thread is occupied.
_CHECK_INTERVAL = 0.1


class ExclusiveIsland:
    """An island that this node holds and no other node does, until it is
    released or lost. It renews itself.

    Python cannot stop a thread from outside, so how a loss reaches the work
    depends on what that is:

    - a coroutine: :meth:`run` cancels it and raises :class:`ClaimLostError`;
    - blocking work: call :meth:`check` between its steps, or have another
      thread in :meth:`wait_lost`.

    A loss is told at the latest 20 seconds after the node was cut off, and at
    least 10 seconds before another node can have the island. Leaving the
    ``with`` block of a claim that was lost raises :class:`ClaimLostError` as well.

    What the claim cannot do is take back what this node has already sent. A
    process that was paused may have a request on its way that arrives after the
    next holder has started. Hand :attr:`fencing_token` to the resource with
    every request, and let it refuse a token lower than the highest it has seen.

    Release it when the work is done, best with ``with`` or ``async with``. A
    claim that is garbage collected without that is released too, with a
    ``ResourceWarning``: do not rely on it.
    """

    def __init__(self, native: Any) -> None:
        self._native = native
        self._released = False

    @property
    def island(self) -> int:
        """The island held."""
        return self._native.island

    @property
    def fencing_token(self) -> int:
        """A number that is higher for every later holder of the island, on
        whatever node, and stays the same for this claim. Above 2**53: do not
        convert it to ``float``.

        A voter that restarts forgets the numbers it has seen; then the wall
        clocks of the claimants order them, which have to agree within 20
        seconds."""
        return self._native.fencing_token

    def check(self) -> None:
        """Raise :class:`ClaimLostError` unless the island is held right now."""
        self._native.check()

    def wait_lost(self, timeout: Optional[float] = None) -> bool:
        """Block until the claim is lost or released, for ``timeout`` seconds at
        most. ``True`` if it was, ``False`` if the island is still held."""
        return self._native.wait_lost(timeout)

    async def run(self, job: Coroutine[Any, Any, T]) -> T:
        """Run the coroutine ``job`` while the island is held.

        Returns what ``job`` returns if the island was held until then. If the
        claim is lost, ``job`` is cancelled, and once it has ended this raises
        :class:`ClaimLostError`, whatever the job made of the cancellation. A job
        that blocks the event loop is told only when it yields.

        The claim is still held afterwards: run the next job, or release it.
        """
        try:
            self.check()
        except ClaimLostError:
            job.close()
            raise
        task = asyncio.ensure_future(job)
        try:
            while not task.done():
                await asyncio.wait({task}, timeout=_CHECK_INTERVAL)
                self.check()
        except BaseException:
            # Lost, or this very call was cancelled: stop the job, and wait
            # until it has stopped.
            if not task.done():
                task.cancel()
                await asyncio.wait({task})
            if not task.cancelled():
                task.exception()  # seen: the claim's error is the one to raise
            raise
        return task.result()

    def release(self) -> None:
        """Give the island back, so that another node can have it at once.

        Raises :class:`ClaimLostError` if the claim had been lost before: the work may
        then have overlapped with another node's. Further calls do nothing."""
        if not self._released:
            self._released = True
            self._native.release()

    def __enter__(self) -> "ExclusiveIsland":
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool:
        try:
            self.release()
        except ClaimLostError:
            if exc_type is None:
                raise
        return False

    async def __aenter__(self) -> "ExclusiveIsland":
        return self

    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool:
        # Sends a datagram to each voter and waits for no answer.
        return self.__exit__(exc_type, exc_value, traceback)

    def __del__(self) -> None:
        if not getattr(self, "_released", True):
            warnings.warn(
                f"an exclusive claim of island {self._native.island:#x} was garbage "
                "collected without release()",
                ResourceWarning,
                stacklevel=2,
                source=self,
            )
            # Dropping the native claim releases the island in the background.

    def __repr__(self) -> str:
        return repr(self._native)
