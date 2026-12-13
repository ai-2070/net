"""NetDb wrapper — unified query façade across enabled CortEX adapters.

Sits on top of the PyO3 binding at ``net._net``. Adds:

- Re-exports of :class:`NetDb`, :class:`NetDbError`.
- :func:`netdb_cm` — context-manager helper that opens a NetDb and
  closes it on scope exit.

Example::

    import net_sdk.netdb as netdb

    with netdb.netdb_cm(origin_hash=0xDEADBEEF,
                        persistent_dir="/var/lib/net/netdb", persistent=True,
                        with_tasks=True, with_memories=True) as db:
        tasks = db.tasks          # a property; None if not enabled
        bundle = db.snapshot()    # bytes; persist them as they are

A NetDb owns its RedEX manager: it builds one from ``persistent_dir``
rather than taking one, so there is no manager argument.

Snapshot bundles round-trip with the Rust + napi + Go bindings: a
bundle captured here restores cleanly in any other binding.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator, Optional

try:
    from net import (  # type: ignore[attr-defined]
        NetDb,
        NetDbError,
    )
except ImportError as e:  # pragma: no cover
    raise ImportError(
        "NetDb SDK symbols not present in `net._net`. Rebuild the wheel "
        "with `--features cortex`, e.g. `maturin develop --features cortex`."
    ) from e


__all__ = [
    "NetDb",
    "NetDbError",
    "netdb_cm",
]


@contextmanager
def netdb_cm(
    *,
    origin_hash: int,
    persistent_dir: Optional[str] = None,
    persistent: bool = False,
    with_tasks: bool = False,
    with_memories: bool = False,
) -> Iterator[NetDb]:
    """Open a NetDb and close it on scope exit.

    The arguments are those of ``NetDb.open``, and like it they are
    keyword-only. This helper used to take a ``Redex`` as its first
    positional argument and pass it on, which ``NetDb.open`` has never
    accepted, so every call raised ``TypeError``. The parameters are
    spelled out here, rather than forwarded as ``**kwargs``, so the two
    signatures cannot drift apart unnoticed again.
    """
    db = NetDb.open(
        origin_hash=origin_hash,
        persistent_dir=persistent_dir,
        persistent=persistent,
        with_tasks=with_tasks,
        with_memories=with_memories,
    )
    try:
        yield db
    finally:
        try:
            db.close()
        except NetDbError:
            pass
