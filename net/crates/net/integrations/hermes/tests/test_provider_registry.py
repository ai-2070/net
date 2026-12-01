"""Provider seams against the shape of Hermes's real tool registry. Needs no
native wheel: only the plugin package is loaded."""

from __future__ import annotations


def _install_registry(monkeypatch, reg):
    import sys
    import types

    tools_mod = types.ModuleType("tools")
    registry_mod = types.ModuleType("tools.registry")
    registry_mod.registry = reg
    tools_mod.registry = registry_mod
    monkeypatch.setitem(sys.modules, "tools", tools_mod)
    monkeypatch.setitem(sys.modules, "tools.registry", registry_mod)


class _HermesShapedRegistry:
    """The shape of Hermes's real ``ToolRegistry``: entries in a private
    ``_tools``, read through ``get_all_entries`` / ``get_entry``, and a
    synchronous ``dispatch`` that returns the normalized result."""

    def __init__(self, entries):
        self._tools = {e.name: e for e in entries}

    def get_all_entries(self):
        return list(self._tools.values())

    def get_entry(self, name, *, scope=None):
        return self._tools.get(name)

    def get_all_tool_names(self):
        return sorted(self._tools)

    def dispatch(self, name, args, *, scope=None, **kwargs):
        return {"ran": name, "args": args}


def test_list_tools_reads_the_real_hermes_registry_api(plugin, monkeypatch):
    """BUG_AUDIT_2026_11_14 HERMES-03: Hermes's registry has no public
    ``tools`` mapping, so enumerating it published nothing. The adapter must
    use the registry's public API, and dispatch must accept its synchronous
    result."""
    import asyncio

    class Entry:
        def __init__(self, name, toolset):
            self.name = name
            self.toolset = toolset
            self.schema = {"parameters": {"type": "object"}, "description": "d"}
            self.description = "a local tool"

    reg = _HermesShapedRegistry([Entry("read_file", "file"), Entry("net_join", "net")])
    _install_registry(monkeypatch, reg)

    list_tools, dispatch, _approve, is_dangerous = plugin.provider._hermes_adapters()
    assert [name for name, _d, _s in list_tools()] == ["read_file"]
    assert asyncio.run(dispatch("read_file", {"path": "x"})) == {
        "ran": "read_file",
        "args": {"path": "x"},
    }
    # Unknown to the registry: gated by the name heuristic (fail-safe).
    assert is_dangerous("frobnicate") is True


def test_a_synchronous_dispatch_runs_off_the_dispatcher_loop(plugin, monkeypatch):
    """HERMES-03 review follow-up: the callback runs on the binding's one
    dispatcher loop, so a blocking tool must not hold it up."""
    import asyncio
    import threading

    release = threading.Event()

    class Blocking(_HermesShapedRegistry):
        def dispatch(self, name, args, *, scope=None, **kwargs):
            # Bounded: with dispatch on the loop nothing can release it.
            return {"released": release.wait(timeout=2.0)}

    _install_registry(monkeypatch, Blocking([]))
    _list, dispatch, _approve, _dangerous = plugin.provider._hermes_adapters()

    async def drive():
        call = asyncio.ensure_future(dispatch("slow", {}))
        await asyncio.sleep(0)  # the dispatch has begun
        # Another handler on the same loop gets to run and frees the tool.
        asyncio.get_running_loop().call_soon(release.set)
        return await call

    assert asyncio.run(drive()) == {"released": True}, "the tool blocked the dispatcher loop"


def test_an_async_dispatch_runs_on_the_dispatcher_loop(plugin, monkeypatch):
    """A registry whose dispatch is itself a coroutine function, and one that
    returns an awaitable from a plain function, both still resolve."""
    import asyncio
    import threading

    class AsyncDispatch(_HermesShapedRegistry):
        async def dispatch(self, name, args, *, scope=None, **kwargs):
            return threading.get_ident()

    class ReturnsAwaitable(_HermesShapedRegistry):
        def dispatch(self, name, args, *, scope=None, **kwargs):
            async def run():
                return threading.get_ident()

            return run()

    async def drive(dispatch):
        return await dispatch("t", {}) == threading.get_ident()

    for reg in (AsyncDispatch([]), ReturnsAwaitable([])):
        _install_registry(monkeypatch, reg)
        dispatch = plugin.provider._hermes_adapters()[1]
        assert asyncio.run(drive(dispatch)), type(reg).__name__
