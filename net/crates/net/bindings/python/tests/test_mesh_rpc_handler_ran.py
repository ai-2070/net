"""``call_with_retry`` does not run a handler again when only its reply was
lost, over two real meshes. A reply over the 1 MiB limit is replaced by an
error after its handler ran; a handler that fails has the same status and no
such mark.
"""

import pytest

pytest.importorskip("net._net")

from net import MeshRpc, RpcServerError  # noqa: E402
from net.mesh_rpc import RetryPolicy, TypedMeshRpc  # noqa: E402


def test_a_handler_whose_reply_was_lost_is_not_run_again(mesh_pair) -> None:
    provider, peer = mesh_pair
    provider_rpc = TypedMeshRpc(MeshRpc(provider))
    peer_rpc = TypedMeshRpc(MeshRpc(peer))
    runs = {"lost": 0, "failing": 0}

    def lost(req):
        runs["lost"] += 1
        return "x" * (2 * 1024 * 1024)

    def failing(req):
        runs["failing"] += 1
        raise RuntimeError("boom")

    def failure(service: str, **policy) -> RpcServerError:
        retry = RetryPolicy(max_attempts=3, initial_backoff_ms=1, **policy)
        with pytest.raises(RpcServerError) as caught:
            peer_rpc.call_with_retry(provider.node_id, service, {}, retry)
        assert "status=0x0006" in str(caught.value)
        return caught.value

    handles = [provider_rpc.serve("ran.lost", lost), provider_rpc.serve("ran.failing", failing)]
    try:
        assert failure("ran.lost").handler_ran is True
        assert runs["lost"] == 1

        assert failure("ran.failing").handler_ran is False
        assert runs["failing"] == 3

        # The caller's own predicate has the final say.
        failure("ran.lost", retryable=lambda err: True)
        assert runs["lost"] == 4
    finally:
        for handle in handles:
            handle.close()
