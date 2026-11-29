"""Promotion and federation service lifecycles (BUG_AUDIT_2026_11_14
HERMES-05/06/07). Needs no native wheel: the promoters run against recording
doubles, and the pin store is replaced by a fake."""

from __future__ import annotations

import asyncio
import sys
import time
import types

import pytest


class RecordingRegistrar:
    def __init__(self) -> None:
        self.live: dict = {}

    # pins.Registrar
    def register_pinned(self, *, name, schema, handler, check_fn, description) -> None:
        self.live[name] = handler

    def deregister_pinned(self, name: str) -> None:
        self.live.pop(name, None)

    # federate.Registrar
    def register_federated(self, *, name, schema, handler, check_fn, description) -> None:
        self.live[name] = handler

    def deregister_federated(self, name: str) -> None:
        self.live.pop(name, None)


def _ok(cap_id):
    async def describe(_cap):
        return {"status": "ok", "name": cap_id, "input_schema": {"type": "object"}}

    return describe


def _pin_promoter(plugin, registrar, describe):
    return plugin.pins.PinPromoter(
        registrar=registrar,
        describe=describe,
        check_fn=lambda: True,
        pin_store_path="unused",
    )


def test_stop_before_the_worker_starts_still_stops_it(plugin, monkeypatch):
    """HERMES-07: stop() called before the worker thread published its loop
    and task must still stop it. Before, stop saw None, sent nothing, timed out
    joining, and the loop then ran forever under a discarded handle."""
    real_new_loop = asyncio.new_event_loop
    started = []

    def slow_new_loop():
        time.sleep(0.3)  # the worker is still starting when stop() runs
        return real_new_loop()

    class Forever:
        async def run(self):
            started.append(True)
            await asyncio.Event().wait()

        def retire_all(self):
            pass

    monkeypatch.setattr(plugin.pins.asyncio, "new_event_loop", slow_new_loop)
    service = plugin.pins.PinPromotionService(Forever())
    service.start()
    thread = service._thread
    service.stop()
    thread.join(timeout=3.0)
    assert not thread.is_alive(), "the promotion loop outlived its stop()"
    assert started == [], "a stopped service must not begin its loop"


def test_stop_before_the_federation_worker_starts_still_stops_it(plugin, monkeypatch):
    """HERMES-07, federation half."""
    real_new_loop = asyncio.new_event_loop

    def slow_new_loop():
        time.sleep(0.3)
        return real_new_loop()

    async def search():
        return []

    promoter = plugin.federate.FederationPromoter(
        registrar=RecordingRegistrar(),
        describe=_ok("x"),
        invoke=None,
        check_fn=lambda: True,
    )
    monkeypatch.setattr(plugin.federate.asyncio, "new_event_loop", slow_new_loop)
    service = plugin.federate.FederationService(promoter, search, interval_seconds=1.0)
    service.start()
    thread = service._thread
    service.stop()
    thread.join(timeout=3.0)
    assert not thread.is_alive(), "the federation loop outlived its stop()"


def test_stopping_the_pin_service_retires_its_tools(plugin):
    """HERMES-06: tools a service promoted are retired when it stops, so no
    host registration is left without an owner for the next service."""
    registrar = RecordingRegistrar()
    promoter = _pin_promoter(plugin, registrar, _ok("prov/tool"))
    asyncio.run(promoter._promote("prov/tool"))
    assert registrar.live, "precondition: the pin was promoted"
    plugin.pins.PinPromotionService(promoter).stop()
    assert registrar.live == {}, "a stopped service must not leave its tools registered"


def test_stopping_the_federation_service_retires_its_tools(plugin):
    """HERMES-06, federation half."""
    registrar = RecordingRegistrar()
    promoter = plugin.federate.FederationPromoter(
        registrar=registrar,
        describe=_ok("prov/tool"),
        invoke=None,
        check_fn=lambda: True,
    )
    asyncio.run(promoter._promote("prov/tool", {"cap_id": "prov/tool", "providers": []}))
    assert registrar.live, "precondition: the capability was federated"

    async def search():
        return []

    plugin.federate.FederationService(promoter, search).stop()
    assert registrar.live == {}


def test_a_failed_initial_describe_is_retried_while_approved(plugin, monkeypatch):
    """HERMES-05: an approved pin whose provider was unavailable at the first
    describe is promoted once it recovers, with no approval change. Before, the
    failure was abandoned: the watcher only reports approval changes."""
    attempts = []

    async def describe(cap_id):
        attempts.append(cap_id)
        if len(attempts) < 3:
            return {"status": "unavailable"}
        return {"status": "ok", "name": cap_id, "input_schema": {"type": "object"}}

    class NeverChanges:
        def __aiter__(self):
            return self

        async def __anext__(self):
            await asyncio.Event().wait()

    class FakeStore:
        def __init__(self, _path):
            pass

        async def snapshot_and_watch(self):
            return ["prov/tool"], NeverChanges()

    fake = types.ModuleType("net_sdk")
    fake.AsyncPinStore = FakeStore
    monkeypatch.setitem(sys.modules, "net_sdk", fake)

    registrar = RecordingRegistrar()
    promoter = _pin_promoter(plugin, registrar, describe)
    promoter.RETRY_MIN_SECONDS = 0.02
    promoter.RETRY_MAX_SECONDS = 0.05

    async def drive():
        task = asyncio.ensure_future(promoter.run())
        deadline = time.monotonic() + 3.0
        while not registrar.live and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(drive())
    assert registrar.live, f"the pin was never promoted after recovery ({len(attempts)} describes)"
    assert len(attempts) >= 3
