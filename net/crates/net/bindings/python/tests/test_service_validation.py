"""Optional validation of nRPC bodies against a described service, through
the Python binding (NRPC_SERVICE_RETURN_TYPES_PLAN, phase 8).

The checks themselves are the Rust core's: this binding carries no
validator of its own. These tests drive them over two real meshes: a
provider checking requests and its own replies, a caller checking its own
requests and the replies it gets, and the same for a stream's items.
"""

import json
import time

import pytest

pytest.importorskip("net._net")

from net import (  # noqa: E402
    MeshRpc,
    RpcCodecError,
    RpcError,
    RpcServerError,
    ServiceValidator,
)
from net.mesh_rpc import TypedMeshRpc, schema_violation  # noqa: E402

REQUEST = json.dumps(
    {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
        "additionalProperties": False,
    }
)
REPLY = json.dumps(
    {
        "type": "object",
        "properties": {"summary": {"type": "string"}},
        "required": ["summary"],
    }
)
TICK = json.dumps(
    {
        "type": "object",
        "properties": {"seq": {"type": "integer"}},
        "required": ["seq"],
    }
)


def _eventually(read, want):
    for _ in range(400):
        found = read()
        if found is not None and want(found):
            return found
        time.sleep(0.025)
    raise AssertionError(f"never held; last read {read()!r}")


def _summarize(runs):
    """Echoes ``text`` as ``summary``; the text ``break`` returns a reply
    its own schema rejects."""

    def handler(req):
        runs.append(req)
        if req["text"] == "break":
            return {"digest": "not declared"}
        return {"summary": str(req["text"])}

    return handler


def _ticks(req, sink):
    """Emits ``count`` ticks; item ``bad_at`` breaks the item schema."""
    for seq in range(req["count"]):
        sink.send({"oops": seq} if seq == req.get("bad_at") else {"seq": seq})
        time.sleep(0.002)


def test_a_provider_refuses_a_bad_request_and_withholds_its_own_broken_reply(
    mesh_pair,
) -> None:
    peer, provider = mesh_pair
    provider_rpc = TypedMeshRpc(MeshRpc(provider))
    peer_rpc = TypedMeshRpc(MeshRpc(peer))
    runs: list = []

    with provider_rpc.describe_service(
        "summarize", input_schema=REQUEST, output_schema=REPLY
    ):
        serving = provider_rpc.serve(
            "summarize", _summarize(runs), check_requests=True, check_replies=True
        )

        # A request the schema rejects: the handler does not run.
        with pytest.raises(RpcServerError) as refused:
            peer_rpc.call(provider.node_id, "summarize", {"text": 7})
        assert runs == []
        violation = schema_violation(refused.value)
        assert violation is not None
        assert (violation["side"], violation["direction"]) == ("provider", "request")
        assert "status=0x8002" in str(refused.value)

        # A reply that breaks the provider's own schema is never a success.
        with pytest.raises(RpcServerError) as withheld:
            peer_rpc.call(provider.node_id, "summarize", {"text": "break"})
        assert len(runs) == 1
        violation = schema_violation(withheld.value)
        assert violation is not None
        assert (violation["side"], violation["direction"]) == ("provider", "reply")
        assert "status=0x8003" in str(withheld.value)

        assert peer_rpc.call(provider.node_id, "summarize", {"text": "net"}) == {
            "summary": "net"
        }
        serving.close()


def test_a_provider_refuses_checks_it_cannot_run(mesh_pair) -> None:
    _, provider = mesh_pair
    rpc = TypedMeshRpc(MeshRpc(provider))
    handler = _summarize([])
    # Not described at all.
    with pytest.raises(RpcError, match="`summarize` is not described"):
        rpc.serve("summarize", handler, check_replies=True)

    # A reply schema only: request checks have nothing to check against.
    with rpc.describe_service("summarize", output_schema=REPLY):
        with pytest.raises(RpcError, match="declares no request schema"):
            rpc.serve("summarize", handler, check_requests=True, check_replies=True)
        # The name is still free, and the checks it can run are accepted.
        rpc.serve("summarize", handler, check_replies=True).close()


def test_a_caller_checks_its_own_request_and_the_reply_it_gets(mesh_pair) -> None:
    peer, provider = mesh_pair
    provider_rpc = TypedMeshRpc(MeshRpc(provider))
    peer_rpc = TypedMeshRpc(MeshRpc(peer))
    runs: list = []

    # This provider checks nothing: every verdict below is the caller's.
    with provider_rpc.describe_service(
        "summarize", input_schema=REQUEST, output_schema=REPLY
    ):
        serving = provider_rpc.serve("summarize", _summarize(runs))
        provider.announce_capabilities({})
        _eventually(
            lambda: peer_rpc.service_descriptor(provider.node_id, "summarize"),
            lambda s: s["input_schema"] is not None and s["whole"],
        )

        # Compiled once, from what the provider announced.
        validator = peer_rpc.service_validator(provider.node_id, "summarize")
        assert isinstance(validator, ServiceValidator)
        assert validator.service == "summarize"
        assert validator.checks_requests and validator.checks_replies

        def call(request, requests, replies):
            return peer_rpc.call(
                provider.node_id,
                "summarize",
                request,
                {
                    "validate": {
                        "validator": validator,
                        "requests": requests,
                        "replies": replies,
                    }
                },
            )

        # Its own request: refused here, nothing sent.
        with pytest.raises(RpcCodecError) as own:
            call({"text": 7}, True, True)
        assert runs == []
        violation = schema_violation(own.value)
        assert violation is not None
        assert (violation["side"], violation["direction"]) == ("caller", "request")

        # The reply: the provider answered with something it did not declare.
        with pytest.raises(RpcCodecError) as reply:
            call({"text": "break"}, True, True)
        assert len(runs) == 1
        violation = schema_violation(reply.value)
        assert violation is not None
        assert (violation["side"], violation["direction"]) == ("caller", "reply")

        assert call({"text": "net"}, True, True) == {"summary": "net"}
        # Each check is its own switch.
        assert call({"text": "break"}, True, False) == {"digest": "not declared"}
        assert call({"text": "net", "mode": "x"}, False, True) == {"summary": "net"}
        # The routed call honors the same option.
        with pytest.raises(RpcCodecError):
            peer_rpc.call_service(
                "summarize",
                {"text": 7},
                {"validate": {"validator": validator, "requests": True}},
            )
        serving.close()


def test_validate_is_honored_or_refused_on_every_call_that_takes_options(
    mesh_pair,
) -> None:
    """``validate`` is never accepted and then ignored: a call that checked
    nothing would look validated to whoever wrote it. Retried and hedged
    calls run the checks; client-streaming and duplex calls, which do not
    check bodies, refuse the option before anything is opened."""
    import asyncio

    from net.mesh_rpc import AsyncTypedMeshRpc, HedgePolicy, RetryPolicy

    peer, provider = mesh_pair
    provider_rpc = TypedMeshRpc(MeshRpc(provider))
    peer_rpc = TypedMeshRpc(MeshRpc(peer))
    runs: list = []
    serving = provider_rpc.serve("summarize", _summarize(runs))
    validator = ServiceValidator.compile(
        "summarize", input_schema=REQUEST, output_schema=REPLY
    )
    validate = {
        "validate": {"validator": validator, "requests": True, "replies": True}
    }
    target = provider.node_id
    retry = RetryPolicy(max_attempts=3, initial_backoff_ms=1)
    hedge = HedgePolicy(delay_ms=0, hedges=0)

    calls = {
        "call_with_retry": lambda req: peer_rpc.call_with_retry(
            target, "summarize", req, retry, validate
        ),
        "call_with_hedge_to": lambda req: peer_rpc.call_with_hedge_to(
            [target], "summarize", req, hedge, validate
        ),
    }
    for name, call in calls.items():
        before = len(runs)
        # The request is checked once, and a bad one is not sent or retried.
        with pytest.raises(RpcCodecError) as own:
            call({"text": 7})
        assert schema_violation(own.value)["direction"] == "request", name
        assert len(runs) == before, name
        # The reply is checked before it is returned.
        with pytest.raises(RpcCodecError) as reply:
            call({"text": "break"})
        assert schema_violation(reply.value)["direction"] == "reply", name
        assert call({"text": "net"}) == {"summary": "net"}, name

    for method in ("call_client_stream", "call_duplex"):
        with pytest.raises(RpcError, match=f"{method} does not check bodies"):
            getattr(peer_rpc, method)(target, "summarize", validate)

    async def refused_async() -> None:
        async_rpc = AsyncTypedMeshRpc.from_mesh(peer)
        for method in ("call_client_stream", "call_duplex"):
            with pytest.raises(RpcError, match=f"{method} does not check bodies"):
                await getattr(async_rpc, method)(target, "summarize", validate)

    asyncio.run(refused_async())
    serving.close()


def test_a_validator_is_built_from_a_description_and_refuses_what_it_cannot_check() -> (
    None
):
    validator = ServiceValidator.compile("summarize", output_schema=REPLY)
    assert not validator.checks_requests
    assert validator.checks_replies
    validator.check_reply(b'{"summary":"s"}')
    with pytest.raises(
        RpcCodecError, match="nrpc:codec_decode: net-schema-violation:reply: "
    ):
        validator.check_reply(b'{"digest":"d"}')
    # Not JSON matches no schema.
    with pytest.raises(
        RpcCodecError, match="net-schema-violation:reply: the reply is not JSON"
    ):
        validator.check_reply(b"not json")

    # Only JSON bodies can be checked.
    with pytest.raises(RpcError, match="postcard"):
        ServiceValidator.compile("svc", output_schema=REPLY, codec="postcard")
    # A schema may only refer to itself: nothing is ever fetched.
    with pytest.raises(RpcError, match="validate failed"):
        ServiceValidator.compile(
            "svc", output_schema='{"$ref":"https://example.com/reply.json"}'
        )


def test_an_applications_own_use_of_the_status_is_not_a_violation() -> None:
    assert (
        schema_violation(
            RpcServerError("nrpc:server_error: status=0x8002 message=out of stock")
        )
        is None
    )
    # The marker has to agree with the status.
    crossed = RpcServerError(
        "nrpc:server_error: status=0x8002 message=net-schema-violation:reply: x"
    )
    assert schema_violation(crossed) is None
    assert schema_violation(RpcError("nrpc:timeout: elapsed_ms=5")) is None


def test_a_provider_withholds_the_first_stream_item_its_schema_rejects(
    mesh_pair,
) -> None:
    peer, provider = mesh_pair
    provider_rpc = TypedMeshRpc(MeshRpc(provider))
    peer_rpc = TypedMeshRpc(MeshRpc(peer))

    with provider_rpc.describe_service("ticks", output_schema=TICK):
        serving = provider_rpc.serve_streaming("ticks", _ticks, check_replies=True)

        stream = peer_rpc.call_streaming(
            provider.node_id, "ticks", {"count": 6, "bad_at": 2}
        )
        assert next(stream) == {"seq": 0}
        assert next(stream) == {"seq": 1}
        with pytest.raises(RpcServerError) as verdict:
            next(stream)
        violation = schema_violation(verdict.value)
        assert violation is not None
        assert (violation["side"], violation["direction"]) == ("provider", "reply")
        stream.close()

        # A stream whose items all match closes cleanly.
        clean = peer_rpc.call_streaming(provider.node_id, "ticks", {"count": 3})
        assert [item["seq"] for item in clean] == [0, 1, 2]
        serving.close()


def test_a_caller_gets_the_violation_in_place_of_the_first_item_that_fails(
    mesh_pair,
) -> None:
    peer, provider = mesh_pair
    provider_rpc = TypedMeshRpc(MeshRpc(provider))
    peer_rpc = TypedMeshRpc(MeshRpc(peer))
    # This provider checks nothing.
    serving = provider_rpc.serve_streaming("ticks", _ticks)
    validator = ServiceValidator.compile("ticks", output_schema=TICK)

    stream = peer_rpc.call_streaming(
        provider.node_id,
        "ticks",
        {"count": 50, "bad_at": 2},
        {"validate": {"validator": validator, "replies": True}},
    )
    assert next(stream) == {"seq": 0}
    assert next(stream) == {"seq": 1}
    with pytest.raises(RpcCodecError) as broken:
        next(stream)
    violation = schema_violation(broken.value)
    assert violation is not None
    assert (violation["side"], violation["direction"]) == ("caller", "reply")
    # The first error is the last item.
    with pytest.raises(StopIteration):
        next(stream)

    # Without the check the same stream is passed through as it is.
    unchecked = list(
        peer_rpc.call_streaming(provider.node_id, "ticks", {"count": 4, "bad_at": 2})
    )
    assert len(unchecked) == 4
    assert unchecked[2] == {"oops": 2}

    # Asking to check requests with no request schema is refused before
    # anything is sent.
    with pytest.raises(RpcError, match="`ticks` declares no request schema"):
        peer_rpc.call_streaming(
            provider.node_id,
            "ticks",
            {"count": 1},
            {"validate": {"validator": validator, "requests": True}},
        )
    serving.close()


def test_the_async_wrapper_checks_the_same_way(mesh_pair) -> None:
    """``AsyncTypedMeshRpc`` runs the same checks: an ``async def`` handler
    behind provider checks, and an awaited call and stream with the
    caller's."""
    import asyncio

    from net.mesh_rpc import AsyncTypedMeshRpc

    peer, provider = mesh_pair

    async def run() -> None:
        provider_rpc = AsyncTypedMeshRpc.from_mesh(provider)
        peer_rpc = AsyncTypedMeshRpc.from_mesh(peer)

        async def summarize(req):
            if req["text"] == "break":
                return {"digest": "not declared"}
            return {"summary": str(req["text"])}

        async def ticks(req, sink):
            for seq in range(req["count"]):
                sink.send({"oops": seq} if seq == req.get("bad_at") else {"seq": seq})
                await asyncio.sleep(0.002)

        described = provider_rpc.describe_service(
            "summarize", input_schema=REQUEST, output_schema=REPLY
        )
        checked = provider_rpc.serve(
            "summarize", summarize, check_requests=True, check_replies=True
        )
        streaming = provider_rpc.serve_streaming("ticks", ticks)
        try:
            # The provider's verdicts, on an async handler.
            with pytest.raises(RpcServerError) as refused:
                await peer_rpc.call(provider.node_id, "summarize", {"text": 7})
            assert schema_violation(refused.value)["direction"] == "request"
            with pytest.raises(RpcServerError) as withheld:
                await peer_rpc.call(provider.node_id, "summarize", {"text": "break"})
            assert schema_violation(withheld.value)["direction"] == "reply"

            # The caller's own, on an awaited call.
            validator = ServiceValidator.compile(
                "summarize", input_schema=REQUEST, output_schema=REPLY
            )
            validate = {
                "validate": {"validator": validator, "requests": True, "replies": True}
            }
            with pytest.raises(RpcCodecError) as own:
                await peer_rpc.call(
                    provider.node_id, "summarize", {"text": 7}, validate
                )
            assert schema_violation(own.value)["side"] == "caller"
            assert await peer_rpc.call(
                provider.node_id, "summarize", {"text": "net"}, validate
            ) == {"summary": "net"}

            # And on a stream, item by item.
            tick_validator = ServiceValidator.compile("ticks", output_schema=TICK)
            stream = await peer_rpc.call_streaming(
                provider.node_id,
                "ticks",
                {"count": 50, "bad_at": 1},
                {"validate": {"validator": tick_validator, "replies": True}},
            )
            assert await stream.__anext__() == {"seq": 0}
            with pytest.raises(RpcCodecError) as broken:
                await stream.__anext__()
            assert schema_violation(broken.value) == {
                "side": "caller",
                "direction": "reply",
                "detail": schema_violation(broken.value)["detail"],
            }
            with pytest.raises(StopAsyncIteration):
                await stream.__anext__()
        finally:
            checked.close()
            streaming.close()
            described.close()

    asyncio.run(run())
