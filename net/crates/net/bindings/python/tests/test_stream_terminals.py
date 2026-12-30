"""``NetMesh.open_stream_terminals``: being told when a stream ends for good."""

from __future__ import annotations

import pytest

pytest.importorskip("net._net")

SID = 0x4000_0000_0000_00E7


def test_a_failed_send_is_reported_once(mesh_pair_with_link) -> None:
    client, host, link = mesh_pair_with_link
    with client.open_stream_terminals(SID) as terminals:
        assert terminals.stream_id == SID
        with pytest.raises(RuntimeError, match="watched already"):
            client.open_stream_terminals(SID)
        peer = host.node_id
        stream = client.open_stream(peer, SID, reliability="reliable")
        assert terminals.recv(timeout_ms=20) is None
        # Nobody acknowledges this, so closing leaves it unacknowledged.
        link.cut()
        client.send_on_stream(stream, [b"never acknowledged"])
        client.close_stream(peer, SID)

        end = terminals.recv(timeout_ms=10_000)
        assert end is not None
        assert (end.peer_node_id, end.stream_id, end.cause) == (peer, SID, "send_failed")
        assert terminals.recv(timeout_ms=200) is None
    assert terminals.close() is False
    assert terminals.recv() is None
    client.open_stream_terminals(SID).close()
