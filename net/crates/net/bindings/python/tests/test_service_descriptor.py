"""Describing an nRPC service through the Python binding, and reading the
description from a peer (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 5).

Two meshes over real loopback UDP in one process, plus the shared vectors
every binding reads.
"""

import json
import time
from pathlib import Path

import pytest

pytest.importorskip("net._net")

from net import (  # noqa: E402
    MeshRpc,
    RpcError,
    ServiceDescription,
    service_schema_fingerprint,
)
from net.mesh_rpc import TypedMeshRpc  # noqa: E402

REPLY = json.dumps(
    {"properties": {"summary": {"type": "string"}}, "type": "object"},
    separators=(",", ":"),
)
FIXTURE = (
    Path(__file__).resolve().parents[3]
    / "tests"
    / "cross_lang_capability"
    / "service_descriptor.json"
)


def _eventually(read, want):
    """Poll ``read`` until it yields a value ``want`` accepts."""
    for _ in range(400):
        found = read()
        if found is not None and want(found):
            return found
        time.sleep(0.025)
    raise AssertionError(f"never held; last read {read()!r}")


def test_a_peer_reads_what_a_discovered_service_returns(mesh_pair) -> None:
    peer, provider = mesh_pair
    provider_rpc = TypedMeshRpc(MeshRpc(provider))
    peer_rpc = TypedMeshRpc(MeshRpc(peer))

    with provider_rpc.describe_service(
        "summarize", output_schema=REPLY, contract="2"
    ) as description:
        assert isinstance(description, ServiceDescription)
        assert description.service == "summarize"
        described = provider_rpc.serve(
            "summarize", lambda req: {"summary": req["text"]}
        )
        plain = provider_rpc.serve("plain", lambda req: {})
        provider.announce_capabilities({})

        found = _eventually(
            lambda: peer_rpc.service_descriptor(provider.node_id, "summarize"),
            lambda s: s["output_schema"] is not None and s["whole"],
        )
        assert found["output_schema"] == REPLY
        assert found["contract"] == "2"
        # `serve` speaks JSON, so the description says so without being told.
        assert found["codec"] == "json"
        assert found["fingerprint"] == service_schema_fingerprint(
            output_schema=REPLY, codec="json"
        )

        # A service that declares nothing is announced, with nothing declared.
        bare = _eventually(
            lambda: peer_rpc.service_descriptor(provider.node_id, "plain"),
            lambda s: True,
        )
        assert bare == {
            "whole": True,
            "input_schema": None,
            "output_schema": None,
            "codec": None,
            "contract": None,
            "fingerprint": None,
        }
        # One the provider does not serve is not announced at all.
        assert peer_rpc.service_descriptor(provider.node_id, "absent") is None

        assert peer_rpc.service_descriptors("summarize") == [
            (provider.node_id, found)
        ]
        names = [name for name, _ in peer_rpc.node_services(provider.node_id)]
        assert "plain" in names and "summarize" in names

    # Leaving the block withdrew the description; the service runs on.
    assert description.is_closed()
    provider.announce_capabilities({})
    after = _eventually(
        lambda: peer_rpc.service_descriptor(provider.node_id, "summarize"),
        lambda s: s["contract"] is None,
    )
    assert after["codec"] is None and after["output_schema"] is None
    assert provider.node_id in peer_rpc.find_service_nodes("summarize")
    described.close()
    plain.close()


def test_a_call_is_routed_by_contract(mesh_pair) -> None:
    """Phase 9: a caller names the contract it wants as a request header,
    beside ``net-where``, and routing keeps only providers on it."""
    peer, provider = mesh_pair
    provider_rpc = TypedMeshRpc(MeshRpc(provider))
    peer_rpc = TypedMeshRpc(MeshRpc(peer))

    with provider_rpc.describe_service(
        "summarize", output_schema=REPLY, contract="2"
    ):
        serving = provider_rpc.serve(
            "summarize", lambda req: {"summary": req["text"]}
        )
        provider.announce_capabilities({})
        _eventually(
            lambda: peer_rpc.service_descriptor(provider.node_id, "summarize"),
            lambda s: s["contract"] == "2" and s["whole"],
        )

        def on(contract: str) -> dict:
            return {"request_headers": [("net-service-contract", contract.encode())]}

        request = {"text": "net"}
        assert peer_rpc.call_service("summarize", request, on("2")) == {
            "summary": "net"
        }
        # No contract named: routed as before.
        assert peer_rpc.call_service("summarize", request) == {"summary": "net"}
        # A provider exists, none on contract 9: said distinctly.
        with pytest.raises(RpcError, match="no provider matches the selector"):
            peer_rpc.call_service("summarize", request, on("9"))
        serving.close()


def test_what_cannot_be_announced_is_refused(mesh_pair) -> None:
    _, provider = mesh_pair
    rpc = MeshRpc(provider)
    with pytest.raises(RpcError, match="output schema is not a JSON Schema"):
        rpc.describe_service("svc", output_schema="not json")
    with pytest.raises(RpcError, match="contract"):
        rpc.describe_service("svc", contract="TWO")

    first = rpc.describe_service("svc", contract="1")
    with pytest.raises(RpcError, match="already described"):
        rpc.describe_service("svc", contract="2")
    first.close()
    first.close()  # idempotent
    rpc.describe_service("svc", contract="2").close()


def test_a_description_outlives_its_handle(mesh_pair) -> None:
    peer, provider = mesh_pair
    rpc = MeshRpc(provider)
    # Not kept: the mesh holds the description, as it holds a serve
    # registration, so dropping the handle does not withdraw it.
    rpc.describe_service("summarize", contract="2")
    serving = rpc.serve("summarize", lambda req: req)
    provider.announce_capabilities({})
    _eventually(
        lambda: MeshRpc(peer).service_descriptor(provider.node_id, "summarize"),
        lambda s: s["contract"] == "2",
    )
    serving.close()


def test_the_shared_vectors_produce_the_same_fingerprint() -> None:
    cases = json.loads(FIXTURE.read_text(encoding="utf-8"))["cases"]
    assert len(cases) >= 5
    for case in cases:
        declared = case["descriptor"]
        assert (
            service_schema_fingerprint(
                input_schema=declared.get("input_schema"),
                output_schema=declared.get("output_schema"),
                codec=declared.get("codec"),
            )
            == case["fingerprint"]
        ), case["name"]
