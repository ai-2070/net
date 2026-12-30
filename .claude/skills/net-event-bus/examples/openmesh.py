"""Two programs that know nothing of each other meet on an open mesh.

An open mesh is one that anybody may join with its public descriptor.
``NetMesh.join_open`` is the whole of it: the program gets an identity there,
which it keeps, and a hub that carries it to everybody else. Nobody exchanges
keys or addresses, and no hub operator is asked.

The other side of that: whoever is on the mesh can call what you serve.

``NET_OPEN_MESH`` names the mesh, as ``<descriptor file or text>#<root key>``.
For one of your own on this machine, from a checkout of Net:

    cargo run -p net-mesh-sdk --example open_mesh_hub

Expected final line: ``RESULT ok mesh=street path=relayed``
"""

from __future__ import annotations

import os
import tempfile
import time

from net import NetMesh
from net.mesh_rpc import TypedMeshRpc


def main() -> None:
    mesh = os.environ["NET_OPEN_MESH"]
    # Only so that the example leaves nothing behind. Without ``state_dir`` the
    # identity is kept beside the CLI's state, and the next run has it again.
    with (
        tempfile.TemporaryDirectory() as tmp,
        NetMesh.join_open(mesh, "greeter", state_dir=f"{tmp}/greeter") as greeter,
        # Usually another machine.
        NetMesh.join_open(mesh, "caller", state_dir=f"{tmp}/caller") as caller,
    ):
        client = TypedMeshRpc.from_mesh(caller)
        with TypedMeshRpc.from_mesh(greeter).serve("greet", lambda who: f"hello {who}"):
            deadline = time.monotonic() + 20
            while not (providers := client.find_service_nodes("greet")):
                if time.monotonic() > deadline:
                    raise RuntimeError("nobody serves `greet`")
                time.sleep(0.1)

            # Both are attached to the hub and not to each other. This opens a
            # session between them, encrypted end to end; the hub only carries
            # it.
            path = caller.ensure_session(providers[0])
            print(client.call(providers[0], "greet", "stranger"))
            status = caller.open_mesh_status()
            assert status is not None  # only for a node that did not join one
            print(f"RESULT ok mesh={status['mesh']} path={path}")


if __name__ == "__main__":
    main()
