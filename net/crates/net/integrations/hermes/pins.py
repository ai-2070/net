"""Subscription-driven pin promotion for the ``net`` Hermes plugin (Phase 2).

When the operator approves a capability's pin — via ``net mcp pin approve`` or
anywhere on the machine — it graduates from "reachable through
``net_invoke_capability`` with an approval prompt" to a **first-class, typed
Hermes tool** the model can call directly. On unpin / revoke it is retired.

This mirrors ``tools/mcp_tool.py``'s register-diff pattern, but driven by the
SDK's pin-change **subscription** (``AsyncPinStore.snapshot_and_watch`` — an OS
file watcher, not polling), so a cross-process approval promotes the tool within
about a second, no restart. Registration is diff-based: the initial snapshot is
promoted, then each :class:`PinChange` promotes ``added`` and retires
``removed`` — unchanged pins are left in place.

The consent gate still runs on every invoke (the gateway re-reads the shared
store), so a revoked pin fails closed even if its tool is momentarily still
registered before the retire event lands.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from typing import Any, Callable, Dict, Optional

from . import naming, node

logger = logging.getLogger(__name__)

#: The toolset promoted pins live in (distinct from the meta-tools' "net").
PINNED_TOOLSET = "net-pinned"

def pinned_tool_name(cap_id: str) -> str:
    """A stable, Hermes-safe, collision-resistant tool name for a pinned
    capability.

    Deterministic — the same ``provider/capability`` id always maps to the same
    name — so a promoted tool keeps its identity across sessions (the plan's
    "pinned tool names are stable"). A ``provider/snake_case`` id keeps its
    readable ``net_pinned__<provider>_<tool>`` name; any id that form would
    fold onto another (``-``, ``.``, extra ``/``, case, length) gets a digest
    of the original id appended — see :mod:`naming`. Interim scheme until the
    SDK allocates the canonical name.
    """
    readable = cap_id.replace("/", "_") if naming.PINNED_READABLE.fullmatch(cap_id) else None
    return naming.tool_name("net_pinned__", cap_id, readable)


def _risk_note(credential_status: str) -> str:
    cs = (credential_status or "").lower()
    if cs == "credentialed":
        return " [risk: runs against stored credentials on the provider]"
    if cs == "external_api":
        return " [risk: calls an external API from the provider]"
    if cs == "unknown":
        return " [risk: credential exposure unknown]"
    return ""


def build_pinned_schema(cap_id: str, detail: Dict[str, Any]) -> Dict[str, Any]:
    """OpenAI-function schema for a promoted pin, from its describe result:
    the live input schema, a provider/risk-tagged description, and the stable
    name."""
    base_desc = detail.get("description") or detail.get("name") or cap_id
    params = detail.get("input_schema")
    if not isinstance(params, dict) or params.get("type") != "object":
        params = {"type": "object", "properties": {}, "additionalProperties": True}
    description = (
        f"[pinned Net capability `{cap_id}`] {base_desc}"
        f"{_risk_note(detail.get('credential_status', ''))}. Runs on another "
        "machine via the Net mesh; consent was pre-approved, so invoke it "
        "directly. If approval was since revoked you'll get requires_approval."
    )
    return {"name": pinned_tool_name(cap_id), "description": description, "parameters": params}


def make_pinned_handler(cap_id: str) -> Callable:
    """An async tool handler bound to one capability id. Invokes it through the
    consent-gated gateway (so a revoked pin fails closed here)."""

    async def handler(args: Dict[str, Any], **_kw) -> str:
        if not node.delegation_valid_for_invoke():
            return json.dumps(
                {
                    "status": "denied",
                    "error": "the gateway delegation is revoked or expired; "
                    "re-approve or renew it before invoking",
                }
            )
        return await node.gateway().invoke(cap_id, json.dumps(args or {}))

    handler.__name__ = f"pinned_{pinned_tool_name(cap_id)}"
    return handler


class PinPromoter:
    """The diff engine: consumes the pin-change subscription and (de)registers
    promoted tools through a :class:`Registrar`. Transport-agnostic and
    dependency-injected (a ``describe`` coroutine + a registrar), so it is
    testable without Hermes or a live provider.
    """

    def __init__(
        self,
        registrar: "Registrar",
        describe: Callable[[str], "asyncio.Future"],
        check_fn: Callable[[], bool],
        pin_store_path: str,
    ) -> None:
        self._registrar = registrar
        self._describe = describe  # async (cap_id) -> describe dict
        self._check_fn = check_fn
        self._path = pin_store_path
        self._registered: Dict[str, str] = {}  # cap_id -> tool name
        self._owners: Dict[str, str] = {}  # tool name -> the cap_id that owns it
        # Tool name -> the capability whose deregistration failed. The host
        # still holds the tool, so the name stays owned; retried after every
        # pin change instead of only on a next `removed` event that, for an
        # already-removed pin, never comes.
        self._retiring: Dict[str, str] = {}
        # Approved capabilities refused for a tool-name collision. No second
        # `added` event arrives for them, so they are retried whenever a name
        # is released.
        self._blocked: set = set()
        # Approved capabilities whose promotion failed (provider unavailable,
        # a describe error). The watcher reports approval changes, never
        # provider recovery, so these are retried on a backoff while still
        # approved (BUG_AUDIT_2026_11_14 HERMES-05).
        self._failed: set = set()
        # Promotions in flight, so the retry task and the watch loop never
        # promote one capability twice.
        self._promoting: set = set()
        # In-flight promotions whose pin was removed while they awaited the
        # provider. The removal event is one-shot, so the promotion itself
        # must not register when it resumes.
        self._withdrawn: set = set()

    async def _promote(self, cap_id: str) -> None:
        if cap_id in self._promoting:
            # Approved again while its promotion is in flight: that promotion
            # registers after all.
            self._withdrawn.discard(cap_id)
            return
        if cap_id in self._registered:
            return
        self._promoting.add(cap_id)
        try:
            await self._promote_once(cap_id)
        finally:
            self._promoting.discard(cap_id)
            self._withdrawn.discard(cap_id)

    async def _promote_once(self, cap_id: str) -> None:
        # The WHOLE promote is guarded — not just describe. A bad describe
        # response, an invalid schema, or a registry rejection (e.g. a name
        # collision) must not propagate out of the watcher loop and silently
        # stop all future promotion for the session.
        try:
            detail = await self._describe(cap_id)
            status = detail.get("status")
            if status not in (None, "ok"):
                logger.warning(
                    "net plugin: cannot promote %s yet (describe: %s)", cap_id, status
                )
                self._note_failed(cap_id)
                return
            if cap_id in self._withdrawn:
                # The pin was removed while describe was in flight.
                logger.info("net plugin: not promoting %s: its pin was removed", cap_id)
                return
            schema = build_pinned_schema(cap_id, detail)
            name = schema["name"]
            owner = self._owners.get(name)
            if owner is not None and owner != cap_id:
                # The host replaces a same-name registration, so promoting
                # would hand `owner`'s tool to this capability (and a later
                # retire of either would remove both). Refuse; it is retried
                # once the name is released (`_retry_pending`).
                self._blocked.add(cap_id)
                logger.warning(
                    "net plugin: not promoting %s: tool name %s is already owned by %s",
                    cap_id,
                    name,
                    owner,
                )
                return
            self._registrar.register_pinned(
                name=name,
                schema=schema,
                handler=make_pinned_handler(cap_id),
                check_fn=self._check_fn,
                description=schema["description"],
            )
        except Exception as e:  # noqa: BLE001 — one bad capability must not sink the loop
            logger.warning("net plugin: could not promote %s: %s", cap_id, e)
            self._note_failed(cap_id)
            return
        self._registered[cap_id] = name
        self._owners[name] = cap_id
        self._blocked.discard(cap_id)
        self._failed.discard(cap_id)
        # A re-promotion of a capability whose earlier retire failed owns the
        # (replaced) registration again: that stale retire must not remove it.
        self._retiring.pop(name, None)
        logger.info("net plugin: promoted pinned capability %s -> tool %s", cap_id, name)

    def _note_failed(self, cap_id: str) -> None:
        """Queue a failed promotion for retry, unless its pin was removed
        while it was in flight: that removal already cleared `_failed`, and
        re-adding it would retry a revoked pin."""
        if cap_id not in self._withdrawn:
            self._failed.add(cap_id)

    def _retire(self, cap_id: str) -> None:
        self._blocked.discard(cap_id)
        self._failed.discard(cap_id)
        if cap_id in self._promoting:
            self._withdrawn.add(cap_id)
        name = self._registered.pop(cap_id, None)
        if name is None:
            return
        # Only the owning capability removes a registration.
        if self._owners.get(name) != cap_id:
            return
        self._deregister(name, cap_id)

    def _deregister(self, name: str, cap_id: str) -> bool:
        try:
            self._registrar.deregister_pinned(name)
        except Exception as e:  # noqa: BLE001 — a failed retire must not sink the loop
            # The host still holds the entry: keep the name owned so no other
            # capability is promoted over it, and retry the removal later.
            logger.warning("net plugin: could not retire %s (tool %s): %s", cap_id, name, e)
            self._retiring[name] = cap_id
            return False
        self._retiring.pop(name, None)
        del self._owners[name]
        logger.info("net plugin: retired pinned capability %s (tool %s)", cap_id, name)
        return True

    async def _retry_pending(self) -> None:
        """Retry failed retires, then — if any name may have been released —
        the promotions refused for a name collision."""
        for name, cap_id in list(self._retiring.items()):
            self._deregister(name, cap_id)
        for cap_id in list(self._blocked):
            await self._promote(cap_id)

    #: Attempts `retire_all` makes at a deregistration the registry refuses.
    RETIRE_ATTEMPTS = 3
    RETIRE_RETRY_SECONDS = 0.05

    def retire_all(self) -> None:
        """Retire every tool this promoter registered (HERMES-06). Called once
        the service's loop has stopped, so nothing promotes concurrently, and
        no later pass retries a refused removal: it is retried here, a bounded
        number of times."""
        for cap_id in list(self._registered):
            self._retire(cap_id)
        for attempt in range(self.RETIRE_ATTEMPTS):
            for name, cap_id in list(self._retiring.items()):
                self._deregister(name, cap_id)
            if not self._retiring:
                break
            if attempt + 1 < self.RETIRE_ATTEMPTS:
                time.sleep(self.RETIRE_RETRY_SECONDS)
        else:
            logger.warning(
                "net plugin: %d pinned tool(s) still registered after stop: %s",
                len(self._retiring),
                sorted(self._retiring),
            )
        self._failed.clear()
        self._blocked.clear()

    async def _retry_failed_forever(self) -> None:
        """Retry failed promotions of still-approved capabilities, on a
        doubling backoff between `RETRY_MIN_SECONDS` and `RETRY_MAX_SECONDS`
        that resets whenever nothing is pending (HERMES-05)."""
        delay = self.RETRY_MIN_SECONDS
        while True:
            await asyncio.sleep(delay)
            if not self._failed:
                delay = self.RETRY_MIN_SECONDS
                continue
            for cap_id in list(self._failed):
                # Removed while an earlier entry of this pass was awaited.
                if cap_id in self._failed:
                    await self._promote(cap_id)
            delay = self.RETRY_MIN_SECONDS if not self._failed else min(delay * 2, self.RETRY_MAX_SECONDS)

    #: Backoff bounds for retrying a failed promotion (HERMES-05).
    RETRY_MIN_SECONDS = 5.0
    RETRY_MAX_SECONDS = 300.0

    async def run(self) -> None:
        """Promote the current snapshot, then apply each subscription delta until
        cancelled. The snapshot + watch is atomic, so nothing is missed between
        the initial read and the first event. Promotions that fail are retried
        beside the watch, as its events only report approval changes."""
        from net_sdk import AsyncPinStore

        store = AsyncPinStore(self._path)
        snapshot, watcher = await store.snapshot_and_watch()
        retry = asyncio.ensure_future(self._retry_failed_forever())
        try:
            for cap_id in snapshot:
                await self._promote(cap_id)
            async for change in watcher:
                for cap_id in change.removed:
                    self._retire(cap_id)
                for cap_id in change.added:
                    await self._promote(cap_id)
                await self._retry_pending()
        finally:
            retry.cancel()


class Registrar:
    """The seam PinPromoter (de)registers through. Production wires it to
    Hermes's tool registry; tests pass a recording double."""

    def register_pinned(self, *, name, schema, handler, check_fn, description) -> None:
        raise NotImplementedError

    def deregister_pinned(self, name: str) -> None:
        raise NotImplementedError


class HermesRegistrar(Registrar):
    """Registers promoted pins as real, async, check-gated ToolEntries directly
    on Hermes's global registry (as ``tools/mcp_tool.py`` does) — this needs the
    per-tool ``check_fn`` / ``is_async`` fields that ``ctx.register_tool``
    forwards but which we set explicitly here for the pinned toolset."""

    def register_pinned(self, *, name, schema, handler, check_fn, description) -> None:
        from tools.registry import registry

        registry.register(
            name=name,
            toolset=PINNED_TOOLSET,
            schema=schema,
            handler=handler,
            check_fn=check_fn,
            is_async=True,
            description=description,
            emoji="\U0001f4cc",
        )

    def deregister_pinned(self, name: str) -> None:
        from tools.registry import registry

        registry.deregister(name)


class PinPromotionService:
    """Owns the background thread + event loop that runs a :class:`PinPromoter`.

    Runs off the main loop (a daemon thread with its own asyncio loop), so it
    doesn't depend on Hermes's loop being live at plugin-load time; the promoted
    tools' handlers still run in Hermes's own dispatch loop.
    """

    def __init__(self, promoter: PinPromoter) -> None:
        self._promoter = promoter
        self._thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._task: Optional[asyncio.Task] = None
        # Orders the worker's publication of loop/task against stop()
        # (HERMES-07).
        self._lifecycle = threading.Lock()
        # Held by stop() through its whole teardown, and taken first by
        # start(): a restart waits until the previous stop has cleared its
        # handles and retired its tools, so that teardown never touches the
        # next generation. Order: _teardown, then _lifecycle; the worker
        # takes only _lifecycle, so stop() can join it while holding this.
        self._teardown = threading.Lock()
        self._stop_requested = False

    def start(self) -> None:
        with self._teardown:
            # The check, the reset and the thread's publication are one step
            # against stop(): a stop() between the reset and the publication would
            # otherwise see no thread, return, and have its request erased.
            with self._lifecycle:
                if self._thread is not None:
                    return
                # A fresh generation: a stop requested for the previous thread
                # does not apply to this one.
                self._stop_requested = False
                self._thread = threading.Thread(target=self._main, name="net-pin-promoter", daemon=True)
                self._thread.start()

    def _main(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        # Publish the loop and task, or honour a stop that came first, as
        # ONE step against stop() (BUG_AUDIT_2026_11_14 HERMES-07). Before,
        # a stop() that ran before this thread published them saw None,
        # sent no cancellation, and the loop then ran forever under a
        # discarded handle.
        with self._lifecycle:
            if self._stop_requested:
                loop.close()
                return
            self._loop = loop
            task = loop.create_task(self._promoter.run())
            self._task = task
        try:
            loop.run_until_complete(task)
        except asyncio.CancelledError:
            pass
        except Exception as e:  # noqa: BLE001 — never crash the host process
            logger.debug("net plugin: pin promotion loop exited: %s", e)
        finally:
            loop.close()

    def stop(self) -> None:
        with self._teardown:
            with self._lifecycle:
                self._stop_requested = True
                loop, task = self._loop, self._task
                thread = self._thread
            # Guard on `is_closed()`: after a prior successful stop the loop is closed,
            # and `call_soon_threadsafe` on a closed loop raises RuntimeError — so an
            # unguarded second stop() would blow up a teardown path documented as
            # idempotent (the plugin's `_shutdown`). The worker's loop may also end
            # on its own and close after this check; nothing is left to cancel then.
            if loop is not None and task is not None and not loop.is_closed():
                try:
                    loop.call_soon_threadsafe(task.cancel)
                except RuntimeError:
                    logger.debug("net plugin: the pin promotion loop had already closed")
            if thread is not None:
                thread.join(timeout=2.0)
                # Only clear the handle if the thread actually stopped — otherwise a
                # later start() would see `_thread is None` and spawn a SECOND
                # promotion loop alongside the still-running one.
                if thread.is_alive():
                    logger.warning(
                        "net plugin: pin promotion thread did not stop within 2s; "
                        "keeping the handle so start() won't spawn a second loop"
                    )
                    # Leave _loop/_task intact so a later stop() retries the cancel.
                    return
                with self._lifecycle:
                    if self._thread is thread:
                        self._thread = None
            # The thread has stopped (or never started): drop the loop/task handles
            # too, so a repeat stop() is a clean no-op rather than touching a closed
            # loop, and a later start() begins from a clean slate.
            self._loop = None
            self._task = None
            # The promoted tools go with the service that owns them
            # (BUG_AUDIT_2026_11_14 HERMES-06). Left registered, they had no owner:
            # a later service starts with an empty ownership map and cannot retire
            # one whose approval was removed meanwhile.
            self._promoter.retire_all()


def start_pin_promotion() -> PinPromotionService:
    """Build the production promoter (Hermes registrar + gateway-backed describe
    + node health check) and start it. Returns a handle to stop at session end.
    """

    async def _describe(cap_id: str) -> Dict[str, Any]:
        return json.loads(await node.gateway().describe(cap_id))

    promoter = PinPromoter(
        registrar=HermesRegistrar(),
        describe=_describe,
        check_fn=node.check_net_available,
        pin_store_path=node.pin_store_path(),
    )
    service = PinPromotionService(promoter)
    service.start()
    logger.info("net plugin: pin promotion subscribed (toolset '%s')", PINNED_TOOLSET)
    return service
