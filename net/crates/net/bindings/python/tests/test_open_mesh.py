"""Joining an open mesh with one call. A hub from the Rust SDK's
``open_mesh_hub`` example, and two programs on it that know nothing of each
other. Needs a Rust toolchain for the hub."""

import os
import shutil
import subprocess
import time

import pytest

net = pytest.importorskip("net")
if not hasattr(net.NetMesh, "join_open"):
    pytest.skip("net was built without `delegation`", allow_module_level=True)

from net.mesh_rpc import TypedMeshRpc  # noqa: E402

CRATE = os.path.join(os.path.dirname(__file__), "..", "..", "..")
HUB = [
    "cargo", "run", "-q", "-p", "net-mesh-sdk", "--features", "net,cortex,fixtures",
    "--example", "open_mesh_hub",
]


@pytest.fixture(scope="module")
def street():
    if shutil.which("cargo") is None:
        pytest.skip("no Rust toolchain to run a hub with")
    pipe = subprocess.PIPE
    with subprocess.Popen(HUB, cwd=CRATE, stdin=pipe, stdout=pipe, text=True) as hub:
        mesh = hub.stdout.readline().strip()
        assert mesh, "the hub did not start"
        yield mesh
        hub.stdin.close()


@pytest.mark.timeout(600)
def test_two_programs_join_and_one_calls_the_other(street, tmp_path):
    def join(app):
        return net.NetMesh.join_open(street, app, state_dir=tmp_path / app)

    greeter, caller = join("greeter"), join("caller")
    try:
        status = caller.open_mesh_status()
        assert status["mesh"] == "street" and status["error"] is None
        assert status["hub"] == greeter.open_mesh_status()["hub"]

        client = TypedMeshRpc.from_mesh(caller)
        with TypedMeshRpc.from_mesh(greeter).serve("greet", lambda who: f"hello {who}"):
            deadline = time.monotonic() + 20
            while greeter.node_id not in client.find_service_nodes("greet"):
                assert time.monotonic() < deadline, "the caller never heard of it"
                time.sleep(0.1)
            # Nobody introduced them; the hub carries the session.
            assert caller.ensure_session(greeter.node_id) == "relayed"
            caller.prove_identity_to(greeter.node_id)
            assert client.call(greeter.node_id, "greet", "stranger") == "hello stranger"

        # One identity, one running program.
        with pytest.raises(RuntimeError, match="in use by another process"):
            join("caller")
        was = caller.node_id
        caller.shutdown()
        assert caller.open_mesh_status() is None
        caller = join("caller")
        assert caller.node_id == was
    finally:
        caller.shutdown()
        greeter.shutdown()


def test_what_cannot_be_joined_says_so(tmp_path):
    with pytest.raises(ValueError, match="root key"):
        net.NetMesh.join_open("./street.mesh", "app", state_dir=tmp_path)
    with pytest.raises(ValueError, match="1-64 characters"):
        net.NetMesh.join_open("street", "a/b", state_dir=tmp_path)
    with pytest.raises(ValueError, match="bind_addr"):
        net.NetMesh.join_open("street", "app", bind_addr="nowhere")
    with net.NetMesh("127.0.0.1:0", "42" * 32) as plain:
        assert plain.open_mesh_status() is None
