"""Capability parts, slice 6 (CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md).

The Python binding surfaces a discovered set's ``complete`` flag
(``capabilities_of`` / ``find_capabilities``), the ``capability_parts``
constructor option, and the typed announce refusal
(``CapabilityAnnounceRefused``, classified by Rust via
``announce_refusal_kind``) against the shared fixture.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from net import CapabilityAnnounceRefused, NetMesh, announce_refusal_kind

PSK = "42" * 32
FIXTURE = (
    Path(__file__).resolve().parents[3]
    / "tests"
    / "cross_lang_capability"
    / "announce_refusal_vectors.json"
)


def _port(seed: int) -> str:
    return f"127.0.0.1:{28700 + seed}"


def _vectors() -> list:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["vectors"]


@pytest.mark.parametrize("vector", _vectors(), ids=lambda v: v["kind"])
def test_the_refusal_fixture_classifies_by_kind(vector: dict) -> None:
    assert announce_refusal_kind(vector["wire"]) == vector["kind"]


def test_other_messages_are_not_refusals() -> None:
    assert announce_refusal_kind("capability: something else") is None
    assert announce_refusal_kind("announce_refused:not_a_kind_yet: x") is None


def test_an_announce_over_a_budget_raises_the_typed_refusal() -> None:
    off = NetMesh(_port(1), PSK, capability_parts=False)
    try:
        with pytest.raises(CapabilityAnnounceRefused) as too_many:
            off.announce_capabilities({"tags": [f"t{i}" for i in range(8193)]})
        assert announce_refusal_kind(str(too_many.value)) == "too_many_tags"
        assert isinstance(too_many.value, RuntimeError), "still a RuntimeError"

        wide = [f"user-tag-{i}-{'x' * 28}" for i in range(300)]
        with pytest.raises(CapabilityAnnounceRefused) as over_packet:
            off.announce_capabilities({"tags": wide})
        assert announce_refusal_kind(str(over_packet.value)) == "over_one_packet"
    finally:
        off.shutdown()

    on = NetMesh(_port(2), PSK, capability_parts=True)
    try:
        on.announce_capabilities({"tags": wide})
    finally:
        on.shutdown()


def test_snapshots_carry_the_complete_flag() -> None:
    m = NetMesh(_port(3), PSK)
    try:
        m.announce_capabilities({"tags": ["role-a"]})
        snap = m.capabilities_of(m.node_id)
        assert snap is not None
        assert snap["node_id"] == m.node_id
        assert snap["complete"] is True
        assert "role-a" in snap["tags"]
        assert isinstance(snap["metadata"], dict)
        assert m.capabilities_of(m.node_id ^ 0xDEAD) is None
        found = m.find_capabilities({"require_tags": ["role-a"]})
        assert [(s["node_id"], s["complete"]) for s in found] == [(m.node_id, True)]
    finally:
        m.shutdown()
