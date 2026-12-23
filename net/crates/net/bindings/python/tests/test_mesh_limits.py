"""The inbound queue, protected-call and replay-guard limits of ``NetMesh``:
a set one is taken, a bad one is refused rather than ignored."""

from __future__ import annotations

import pytest

net = pytest.importorskip("net")

PSK = "42" * 32


def build(**limits: object):
    return net.NetMesh("127.0.0.1:0", PSK, **limits)


def test_limits_are_accepted() -> None:
    node = build(
        inbound_queue_bytes=1_000_000,
        protected_call_limits={"max_active_per_caller": 8},
        admission_replay={"max_entries_per_caller": 99, "fair_share_from_percent": 0},
    )
    node.shutdown()


@pytest.mark.parametrize(
    "limits",
    [
        {"inbound_queue_bytes": 0},
        {"protected_call_limits": {"max_active_node": 0}},
        {"protected_call_limits": {"max_active_nodes": 9}},
        {"admission_replay": {"max_entries": 0}},
        {"admission_replay": {"max_entry": 9}},
        {"admission_replay": {"fair_share_from_percent": 101}},
    ],
)
def test_bad_limits_are_refused(limits: dict) -> None:
    # Not a panic: that would surface as a BaseException.
    with pytest.raises(Exception):
        build(**limits)
