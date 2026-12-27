"""OSDK-L P — the Python org surface through the real native boundary.

Unlike ``test_org_error_vectors.py`` (pure Python by design), this loads the
compiled extension and exercises the actual PyO3 marshaling: credential bytes
crossing, refusals carrying the ``org:`` vocabulary intact across FFI, and
identity provenance being recorded.

Issuance is deliberately absent from every binding (credentials come from the
``net org`` CLI), so these cover the construction and refusal paths a Python
application can reach. A full admitted call needs an adopted node authority,
which is operator setup — covered by the Rust live suite.
"""

from __future__ import annotations


import pytest

net = pytest.importorskip("net", reason="net wheel not built")

# Skip cleanly on a wheel built without the `org` feature.
if not hasattr(net, "OrgCredentials"):
    pytest.skip("net built without the org feature", allow_module_level=True)

from net.org import parse_org_error  # noqa: E402

PSK = "42" * 32
def _addr() -> str:
    """A bind address the OS picks.

    Port 0 asks the kernel for a free ephemeral port, so parallel jobs
    and unrelated processes on the same runner cannot collide. A fixed
    counter (this used to hand out 35100, 35101, ...) fails with
    EADDRINUSE the moment anything else on the machine holds one of
    those numbers, which is a flake nobody can reproduce locally.

    No test in this module dials another mesh in it, so nothing here
    needs a predictable port. A test that does need one can read
    `mesh.local_addr` after construction — that is what the rest of the
    suite does.
    """
    return "127.0.0.1:0"


def _seed(b: int) -> bytes:
    return bytes([b]) * 32


def test_malformed_credentials_refused_with_the_org_vocabulary() -> None:
    with pytest.raises(net.OrgCredentialsError) as ei:
        net.OrgCredentials(b"\x00" * 8, b"\x00" * 8, [], [])
    parsed = parse_org_error(str(ei.value))
    assert parsed.domain == "credentials"
    # The refusal crossed FFI as the shared vocabulary, not as prose.
    assert parsed.kind == "signature_invalid"
    assert parsed.is_local is True


def test_correctly_sized_but_unsigned_credentials_still_refused() -> None:
    # 156 and 185 are the exact wire lengths, so this proves signature
    # verification runs across the boundary rather than a length check.
    with pytest.raises(net.OrgCredentialsError) as ei:
        net.OrgCredentials(b"\x00" * 156, b"\x00" * 185, [], [])
    parsed = parse_org_error(str(ei.value))
    assert parsed.domain == "credentials"
    assert parsed.kind == "signature_invalid"


def test_the_org_error_hierarchy_is_installed() -> None:
    # The subclasses are real exceptions rooted at OrgError, so a caller can
    # `except net.OrgError` and catch every domain.
    assert issubclass(net.OrgCredentialsError, net.OrgError)
    assert issubclass(net.OrgDiscoveryError, net.OrgError)
    assert issubclass(net.OrgAdmissionDeniedError, net.OrgError)
    assert issubclass(net.OrgUnclassifiedError, net.OrgError)


def test_no_way_to_pass_an_audience_secret_as_bytes() -> None:
    # The constructor takes `audience_secret_paths: list[str]` and no bytes
    # sibling. The raw discovery key can never be a Python bytes, so it can
    # never be in GC'd memory. Passing bytes where paths are expected is a
    # type error, not a silent acceptance.
    with pytest.raises((TypeError, ValueError)):
        net.OrgCredentials(b"\x00" * 8, b"\x00" * 8, [], [b"\x00" * 32])


def test_seeded_meshes_are_stable_ephemeral_are_not() -> None:
    # The property the facade's provenance check enforces: a seeded identity is
    # durable (org membership can name it); an unseeded one changes each time.
    s = _seed(0x7A)
    a = net.NetMesh(_addr(), PSK, identity_seed=s)
    b = net.NetMesh(_addr(), PSK, identity_seed=s)
    try:
        assert a.entity_id == b.entity_id
        assert a.node_id == b.node_id
    finally:
        a.shutdown()
        b.shutdown()

    e1 = net.NetMesh(_addr(), PSK)
    e2 = net.NetMesh(_addr(), PSK)
    try:
        assert e1.entity_id != e2.entity_id
    finally:
        e1.shutdown()
        e2.shutdown()


def test_bind_and_serve_are_reachable_on_a_seeded_mesh() -> None:
    mesh = net.NetMesh(_addr(), PSK, identity_seed=_seed(0x51))
    try:
        # The surface exists with the expected shape; a full bind needs an
        # adopted authority (operator setup, in the Rust live suite).
        assert callable(net.OrgClient.bind)
        assert callable(net.serve_org)
        # Building well-formed-but-unsigned credentials still fails across the
        # boundary — proving the whole marshal -> refuse -> raise chain works.
        with pytest.raises(net.OrgError):
            net.OrgCredentials(b"\x00" * 156, b"\x00" * 185, [], [])
    finally:
        mesh.shutdown()


def test_provisioning_surface_exists_and_errors_on_bad_input() -> None:
    # The functions the org surface is non-functional without.
    assert hasattr(net, "install_org_authority")
    assert hasattr(net, "install_provider_grant_audience")

    mesh = net.NetMesh(_addr(), PSK, identity_seed=_seed(0x61))
    try:
        # A nonexistent directory is refused (the error path marshals across FFI).
        with pytest.raises(Exception):
            net.install_org_authority(mesh, "/no/such/authority/dir")
        net.set_session_membership(mesh, [bytes(32)])
        net.set_session_membership(mesh, anyone=True)
        with pytest.raises(ValueError):
            net.set_session_membership(mesh, [bytes(31)])
        with pytest.raises(ValueError, match="membership certificate"):
            net.present_membership(mesh, bytes(8))
        # Right-length but unsigned grant + a bogus secret path is refused —
        # proving grant bytes + a path both cross and the loader runs.
        with pytest.raises(Exception):
            net.install_provider_grant_audience(mesh, bytes(318), "/no/such/secret")
    finally:
        mesh.shutdown()


def test_serve_org_rejects_a_non_callable_handler() -> None:
    # §11 — a non-callable handler is a caller bug, refused at registration with
    # a TypeError rather than surfacing as an application error per request.
    mesh = net.NetMesh(_addr(), PSK, identity_seed=_seed(0x62))
    try:
        with pytest.raises(TypeError):
            net.serve_org(mesh, "svc.read", "granted", 42, None)
    finally:
        mesh.shutdown()


def test_classify_org_error_maps_domains_and_reaches_unclassified() -> None:
    # §8 — `classify_org_error` is the producer that makes `OrgUnclassifiedError`
    # reachable (a live in-version call always raises one of the four typed
    # domains directly). Each domain maps to its typed exception; an unknown or
    # unparseable `org:` string becomes `OrgUnclassifiedError`, never one of the
    # four canonical domains.
    from net.org import classify_org_error

    assert isinstance(
        classify_org_error("org:credentials:signature_invalid: x"),
        net.OrgCredentialsError,
    )
    assert isinstance(
        classify_org_error("org:discovery:no_authorized_provider: x"),
        net.OrgDiscoveryError,
    )
    assert isinstance(
        classify_org_error("org:admission_denied:denied"),
        net.OrgAdmissionDeniedError,
    )
    # `org:rpc:` rides the base class, matching the native `org_err_to_py`.
    rpc = classify_org_error("org:rpc:timeout: x")
    assert isinstance(rpc, net.OrgError)
    assert not isinstance(rpc, net.OrgUnclassifiedError)

    for wire in ("org:frobnicate:whatever: x", "not-an-org-error", "org:"):
        err = classify_org_error(wire)
        assert isinstance(err, net.OrgUnclassifiedError), wire
        # Still an OrgError, so a broad `except OrgError` catches it too.
        assert isinstance(err, net.OrgError), wire
