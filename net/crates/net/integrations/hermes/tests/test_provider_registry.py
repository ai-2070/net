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
