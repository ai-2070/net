"""Typed nRPC wrappers + retry / hedge / circuit-breaker helpers.

Sits on top of the raw ``net.MeshRpc`` pyclass: translates typed
Python objects to/from JSON bytes, and provides pure-Python
implementations of the resilience policies that mirror the Rust
SDK's defaults.

Usage::

    from net import NetMesh
    from net.mesh_rpc import TypedMeshRpc, RetryPolicy

    mesh = NetMesh("127.0.0.1:0", "00..." * 32)
    rpc = TypedMeshRpc(mesh)

    handle = rpc.serve("echo", lambda req: req)
    reply = rpc.call(target_id, "echo", {"hello": "world"})

    # With retry:
    policy = RetryPolicy(max_attempts=3)
    reply = rpc.call_with_retry(target_id, "echo", req, policy=policy)

This module is feature-complete for synchronous Python; native
``async def`` handler support is a follow-up that would require
pyo3-asyncio integration on the binding side.
"""

from __future__ import annotations

import inspect
import json
import random
import threading
import time
from dataclasses import dataclass, field
import re
from typing import Any, Callable, Dict, Iterator, Optional, Sequence, Tuple

# Import the native types lazily so this module loads cleanly even
# when the binding was built without the cortex feature (in which
# case TypedMeshRpc raises a clear error on first use). Most users
# will have cortex enabled.
try:
    from net._net import (
        AsyncClientStreamCall as _RawAsyncClientStreamCall,
        AsyncDuplexCall as _RawAsyncDuplexCall,
        AsyncDuplexSink as _RawAsyncDuplexSink,
        AsyncDuplexStream as _RawAsyncDuplexStream,
        AsyncMeshRpc as _RawAsyncMeshRpc,
        AsyncRpcStream as _RawAsyncRpcStream,
        Cancellable,
        ClientStreamCall as _RawClientStreamCall,
        DuplexCall as _RawDuplexCall,
        DuplexSink as _RawDuplexSink,
        DuplexStream as _RawDuplexStream,
        MeshRpc as _RawMeshRpc,
        RequestStreamRecv as _RawRequestStreamRecv,
        ResponseSinkSend as _RawResponseSinkSend,
        RpcAppError,
        RpcCallEvent as _RawRpcCallEvent,
        RpcCancelledError,
        RpcCapabilityDeniedError,
        RpcCodecError,
        RpcError,
        RpcMetricsSnapshot as _RawRpcMetricsSnapshot,
        RpcNoRouteError,
        RpcServerError,
        RpcStream as _RawRpcStream,
        RpcTimeoutError,
        RpcTransportError,
        ServeHandle,
        ServiceMetrics as _RawServiceMetrics,
    )
except ImportError:  # pragma: no cover — feature-flag path
    _RawMeshRpc = None  # type: ignore[misc,assignment]
    _RawAsyncMeshRpc = None  # type: ignore[misc,assignment]
    _RawAsyncRpcStream = None  # type: ignore[misc,assignment]
    _RawAsyncClientStreamCall = None  # type: ignore[misc,assignment]
    _RawAsyncDuplexCall = None  # type: ignore[misc,assignment]
    _RawAsyncDuplexSink = None  # type: ignore[misc,assignment]
    _RawAsyncDuplexStream = None  # type: ignore[misc,assignment]
    _RawRpcStream = None  # type: ignore[misc,assignment]
    _RawClientStreamCall = None  # type: ignore[misc,assignment]
    _RawDuplexCall = None  # type: ignore[misc,assignment]
    _RawDuplexSink = None  # type: ignore[misc,assignment]
    _RawDuplexStream = None  # type: ignore[misc,assignment]
    _RawRequestStreamRecv = None  # type: ignore[misc,assignment]
    _RawResponseSinkSend = None  # type: ignore[misc,assignment]
    _RawRpcCallEvent = None  # type: ignore[misc,assignment]
    _RawRpcMetricsSnapshot = None  # type: ignore[misc,assignment]
    _RawServiceMetrics = None  # type: ignore[misc,assignment]
    RpcError = Exception  # type: ignore[misc,assignment]
    RpcNoRouteError = RpcError  # type: ignore[misc,assignment]
    RpcTimeoutError = RpcError  # type: ignore[misc,assignment]
    RpcServerError = RpcError  # type: ignore[misc,assignment]
    RpcTransportError = RpcError  # type: ignore[misc,assignment]
    RpcCodecError = RpcError  # type: ignore[misc,assignment]
    RpcCancelledError = RpcError  # type: ignore[misc,assignment]
    RpcCapabilityDeniedError = RpcError  # type: ignore[misc,assignment]

    # Fallback `RpcAppError` carries (status, body) on `args` so the
    # cross-binding semantics still hold against test stubs. The
    # native class registered in lib.rs has the same shape; users
    # writing typed handlers raise it identically in both paths.
    class RpcAppError(RpcError):  # type: ignore[no-redef]
        """Application-status signal for typed serve handlers.

        Arguments: ``(status: int, body: bytes | str)``. The Rust
        side translates this to ``RpcStatus::Application(status)``
        with ``body`` as the response body. Pure-Python fallback
        used when the native module isn't available; same shape so
        user code is portable across both paths.
        """

    # Fallback Cancellable for non-native test paths. The native
    # class hooks into the tokio runtime; the fallback just
    # latches the cancel flag so user code that constructs and
    # cancels works without a built wheel — but cancellation has
    # no effect on whatever stub raw layer is in use.
    class Cancellable:  # type: ignore[no-redef]
        """Caller-side cancel token. Pure-Python fallback used
        when the native module isn't available; cancel() latches
        but doesn't reach into a runtime.
        """

        def __init__(self) -> None:
            self._cancelled = False

        def cancel(self) -> None:
            self._cancelled = True

        def is_cancelled(self) -> bool:
            return self._cancelled

    ServeHandle = Any  # type: ignore[misc,assignment]


# ---------------------------------------------------------------------------
# Status codes — parallel to the Rust SDK's NRPC_TYPED_BAD_REQUEST /
# NRPC_TYPED_HANDLER_ERROR and the Node binding's exports.
# ---------------------------------------------------------------------------

#: Application status: typed handler couldn't decode the request body.
NRPC_TYPED_BAD_REQUEST = 0x8000

#: Application status: typed handler returned an exception.
NRPC_TYPED_HANDLER_ERROR = 0x8001


# ---------------------------------------------------------------------------
# Observer + metrics dataclasses (S2-C3). Mirror the pyo3
# `RpcCallEvent` / `ServiceMetrics` / `RpcMetricsSnapshot` pyclass
# field shapes; we reconstruct the tagged-union `status`
# discriminator from the raw POD's flat `status_kind` /
# `status_message` pair so user code sees a Python-idiomatic
# union instead of two separate fields.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RpcCallStatusOk:
    """Successful response received from the callee."""

    pass


@dataclass(frozen=True)
class RpcCallStatusError:
    """Server returned a typed error or transport-level failure."""

    message: str


@dataclass(frozen=True)
class RpcCallStatusTimeout:
    """``opts.deadline`` expired before the response arrived."""

    pass


@dataclass(frozen=True)
class RpcCallStatusCanceled:
    """Call dropped before completion (cancel-token / drop)."""

    pass


# Type alias for the tagged-union outcome. Use ``isinstance`` to
# discriminate.
RpcCallStatus = Any  # one of the four classes above


@dataclass(frozen=True)
class RpcCallEvent:
    """Single observed RPC call boundary surfaced to the observer.

    The ``status`` field is a tagged union — match with
    ``isinstance`` on one of :class:`RpcCallStatusOk`,
    :class:`RpcCallStatusError`, :class:`RpcCallStatusTimeout`,
    or :class:`RpcCallStatusCanceled` before reading other fields.
    """

    caller: int
    callee: int
    method: str
    latency_ms: int
    status: Any
    request_bytes: int
    response_bytes: int
    direction: str  # "outbound" | "inbound"
    ts_unix_ms: int


@dataclass(frozen=True)
class ServiceMetrics:
    """Per-service caller + server-side counters at a point in time.
    Element of :class:`RpcMetricsSnapshot.services`.
    """

    service: str
    # caller-side
    calls_total: int
    errors_no_route: int
    errors_timeout: int
    errors_server: int
    errors_transport: int
    in_flight: int
    latency_sum_ns: int
    latency_count: int
    latency_buckets: list
    # server-side
    handler_invocations_total: int
    handler_panics_total: int
    handler_in_flight: int
    handler_duration_sum_ns: int
    handler_duration_count: int
    handler_duration_buckets: list
    streaming_chunks_emitted_total: int
    streaming_chunks_dropped_total: int
    capability_denied_total: int


@dataclass(frozen=True)
class RpcMetricsSnapshot:
    """Snapshot of the per-service nRPC metrics registry."""

    services: list  # list[ServiceMetrics]
    #: Cumulative count of observer events dropped because the
    #: observer's bounded buffer was full at the time the
    #: substrate dispatch path fired (v3 / O-A2). A non-zero,
    #: climbing value indicates the installed observer callback
    #: can't keep up with the dispatch rate — push events into a
    #: :class:`queue.Queue` and drain off a dedicated thread.
    observer_dropped_total: int = 0


#: Status-kind discriminants emitted on the pyo3 POD's
#: ``status_kind`` field. Prefer these constants over hard-coding
#: the string literal — a typo silently never fires. Named
#: ``STATUS_KIND_*`` for symmetry with the Node binding and to
#: disambiguate from any future wire-level status-code constants.
STATUS_KIND_OK = "ok"
STATUS_KIND_ERROR = "error"
STATUS_KIND_TIMEOUT = "timeout"
STATUS_KIND_CANCELED = "canceled"

#: Direction-kind discriminants on the pyo3 POD's ``direction``.
DIRECTION_OUTBOUND = "outbound"
DIRECTION_INBOUND = "inbound"


def _raw_event_to_typed(raw: Any) -> RpcCallEvent:
    """Convert the pyo3 POD shape (``RpcCallEvent`` with flat
    ``status_kind`` / ``status_message``) into the Python-idiomatic
    tagged-union :class:`RpcCallEvent`.
    """
    kind = raw.status_kind
    if kind == STATUS_KIND_OK:
        status: Any = RpcCallStatusOk()
    elif kind == STATUS_KIND_ERROR:
        status = RpcCallStatusError(message=raw.status_message or "")
    elif kind == STATUS_KIND_TIMEOUT:
        status = RpcCallStatusTimeout()
    elif kind == STATUS_KIND_CANCELED:
        status = RpcCallStatusCanceled()
    else:
        # Forward-compat: unknown kind falls back to Error(kind)
        # so downstream code surfaces the discriminator string
        # rather than blowing up. Update the union when the
        # substrate adds variants.
        status = RpcCallStatusError(message=f"unknown:{kind}")
    return RpcCallEvent(
        caller=int(raw.caller),
        callee=int(raw.callee),
        method=raw.method,
        latency_ms=int(raw.latency_ms),
        status=status,
        request_bytes=int(raw.request_bytes),
        response_bytes=int(raw.response_bytes),
        direction=raw.direction,
        ts_unix_ms=int(raw.ts_unix_ms),
    )


def _raw_service_metrics_to_typed(raw: Any) -> ServiceMetrics:
    """Convert a pyo3 ``ServiceMetrics`` POD into the Python dataclass."""
    return ServiceMetrics(
        service=raw.service,
        calls_total=int(raw.calls_total),
        errors_no_route=int(raw.errors_no_route),
        errors_timeout=int(raw.errors_timeout),
        errors_server=int(raw.errors_server),
        errors_transport=int(raw.errors_transport),
        in_flight=int(raw.in_flight),
        latency_sum_ns=int(raw.latency_sum_ns),
        latency_count=int(raw.latency_count),
        latency_buckets=list(raw.latency_buckets),
        handler_invocations_total=int(raw.handler_invocations_total),
        handler_panics_total=int(raw.handler_panics_total),
        handler_in_flight=int(raw.handler_in_flight),
        handler_duration_sum_ns=int(raw.handler_duration_sum_ns),
        handler_duration_count=int(raw.handler_duration_count),
        handler_duration_buckets=list(raw.handler_duration_buckets),
        streaming_chunks_emitted_total=int(raw.streaming_chunks_emitted_total),
        streaming_chunks_dropped_total=int(raw.streaming_chunks_dropped_total),
        capability_denied_total=int(raw.capability_denied_total),
    )


def _raw_metrics_snapshot_to_typed(raw: Any) -> RpcMetricsSnapshot:
    """Convert a pyo3 ``RpcMetricsSnapshot`` POD into the dataclass.

    The ``observer_dropped_total`` field on the pyo3 POD is new
    in v3 (O-A2). Older bindings without the field default to 0
    via the dataclass's default value.
    """
    return RpcMetricsSnapshot(
        services=[_raw_service_metrics_to_typed(s) for s in raw.services],
        observer_dropped_total=int(getattr(raw, "observer_dropped_total", 0)),
    )


# ---------------------------------------------------------------------------
# JSON codec helpers.
#
# The typed wrappers wrap the user's Python value with json.dumps /
# loads on each side of the wire. Encode failure (non-serializable
# value) raises RpcCodecError BEFORE the call hits the wire so the
# diagnostic points at the user's call site rather than at the
# server. Decode failure on the response raises RpcCodecError too.
# ---------------------------------------------------------------------------


def _json_encode(value: Any) -> bytes:
    try:
        text = json.dumps(value, separators=(",", ":"))
    except (TypeError, ValueError) as e:
        raise RpcCodecError(f"client encode: {e}") from e
    return text.encode("utf-8")


def _json_decode(buf: bytes) -> Any:
    try:
        return json.loads(buf.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as e:
        raise RpcCodecError(f"client decode: {e}") from e


def _decode_request_or_app_error(req_bytes: bytes) -> Any:
    """Server-side request-bytes decoder used by the typed wrappers'
    ``serve`` paths.

    Tries to decode as JSON. On codec failure, raises ``RpcAppError(
    NRPC_TYPED_BAD_REQUEST, body)`` whose body is the canonical
    ``{"error": "invalid_request", "detail": ...}`` shape — so the
    caller sees a typed app-error rather than the handler crashing
    out as ``Internal``. Used by ``TypedMeshRpc.serve`` and by both
    branches of ``AsyncTypedMeshRpc.serve``.
    """
    try:
        return _json_decode(req_bytes)
    except RpcCodecError as e:
        body = json.dumps(
            {"error": "invalid_request", "detail": str(e)},
            separators=(",", ":"),
        ).encode("utf-8")
        raise RpcAppError(NRPC_TYPED_BAD_REQUEST, body) from e


# ---------------------------------------------------------------------------
# Optional validation against a described service's schemas.
#
# The checks themselves are the Rust core's: ``ServiceValidator`` is a
# native object and this module only decides when to call it. A provider
# checks through ``serve(..., check_requests=..., check_replies=...)``; a
# caller through ``opts={"validate": {...}}`` on a call.
# ---------------------------------------------------------------------------

_VIOLATION_MARKER = "net-schema-violation:"
_CALLER_VIOLATION = re.compile(
    r"nrpc:codec_(encode|decode): " + _VIOLATION_MARKER + r"(request|reply): (.*)\Z",
    re.DOTALL,
)
_PROVIDER_VIOLATION = re.compile(
    r"nrpc:server_error: status=0x(8002|8003) message="
    + _VIOLATION_MARKER
    + r"(request|reply): (.*)\Z",
    re.DOTALL,
)


def schema_violation(err: BaseException) -> Optional[Dict[str, str]]:
    """The schema violation ``err`` reports, or ``None`` when it is some
    other failure: ``{"side": ..., "direction": ..., "detail": ...}``.

    - ``side == "provider"``: the node serving the call answered with
      status ``0x8002`` (it refused the request) or ``0x8003`` (its own
      reply broke its schema and was withheld). This needs no ``validate``
      on the call.
    - ``side == "caller"``: this call's own ``validate`` found the
      mismatch.

    The status alone is not a violation: an application may use
    ``0x8002`` for its own ends, so the marked body has to agree.
    """
    message = str(err)
    found = _PROVIDER_VIOLATION.search(message)
    if found is not None:
        status, direction, detail = found.groups()
        expected = "8002" if direction == "request" else "8003"
        if status != expected:
            return None
        return {"side": "provider", "direction": direction, "detail": detail}
    found = _CALLER_VIOLATION.search(message)
    if found is not None:
        kind, direction, detail = found.groups()
        expected = "encode" if direction == "request" else "decode"
        if kind != expected:
            return None
        return {"side": "caller", "direction": direction, "detail": detail}
    return None


def _no_check(_body: bytes) -> None:
    return None


def _serve_checks(check_requests: bool, check_replies: bool) -> Dict[str, bool]:
    """The keyword arguments the native ``serve`` takes for the checks. Empty
    when none is asked for, so a binding or a test double that predates
    them is called exactly as before."""
    if not (check_requests or check_replies):
        return {}
    return {"check_requests": check_requests, "check_replies": check_replies}


def _refuse_validation(opts: Optional[dict], method: str) -> None:
    """Refuse ``validate`` on a call shape that does not run the checks. A
    call that accepted the option and checked nothing would look validated
    to whoever wrote it."""
    if opts and "validate" in opts:
        raise RpcError(
            f"validate failed: {method} does not check bodies against a schema; "
            "remove `validate`, and check each item with the ServiceValidator"
        )


def _call_checks(
    opts: Optional[dict],
) -> Tuple[Optional[dict], Callable[[bytes], None], Callable[[bytes], None]]:
    """Split ``validate`` off a call's options: the options the native
    call takes, the request check and the reply check.

    ``opts["validate"]`` is ``{"validator": ServiceValidator, "requests":
    bool, "replies": bool}``; each direction is switched on its own. A
    check asked for in a direction the validator has no schema for is
    refused here, before anything is sent: passing every body would be the
    opposite of what was asked for.
    """
    if not opts or "validate" not in opts:
        return opts, _no_check, _no_check
    raw_opts = {k: v for k, v in opts.items() if k != "validate"}
    validation = opts["validate"]
    validator = validation["validator"]
    requests = bool(validation.get("requests", False))
    replies = bool(validation.get("replies", False))
    for wanted, held, direction in (
        (requests, validator.checks_requests, "request"),
        (replies, validator.checks_replies, "reply"),
    ):
        if wanted and not held:
            raise RpcError(
                f"validate failed: `{validator.service}` declares no "
                f"{direction} schema to check against"
            )
    return (
        raw_opts or None,
        validator.check_request if requests else _no_check,
        validator.check_reply if replies else _no_check,
    )


# ---------------------------------------------------------------------------
# TypedRpcStream — typed wrapper around the raw RpcStream iterator.
#
# Yields decoded Python objects; raises RpcCodecError on a chunk
# that fails to decode (and closes the underlying stream so the
# server's handler observes CANCEL).
# ---------------------------------------------------------------------------


class TypedRpcStream:
    """Typed iterator over a streaming RPC. Each iteration yields
    a decoded Python object. Raises ``RpcCodecError`` on a
    malformed chunk (and closes the underlying stream).
    """

    def __init__(
        self, raw: _RawRpcStream, check: Callable[[bytes], None] = _no_check
    ) -> None:
        self._raw = raw
        self._done = False
        # The call's reply check (``validate["replies"]``), run on each
        # item before it is decoded.
        self._check = check

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:
        if self._done:
            raise StopIteration
        try:
            chunk = next(self._raw)
        except StopIteration:
            self._done = True
            raise
        try:
            # An item that breaks the declared schema ends the stream the
            # way one that cannot be decoded does: it is raised in the
            # item's place, and the stream is closed.
            self._check(chunk)
            return _json_decode(chunk)
        except RpcCodecError:
            self._done = True
            try:
                self._raw.close()
            except Exception:
                # Best-effort — don't mask the original codec error.
                pass
            raise

    def grant(self, n: int) -> None:
        """Grant ``n`` flow-control credits to the server pump."""
        self._raw.grant(n)

    def flow_controlled(self) -> bool:
        """``True`` if the call set ``stream_window_initial``."""
        return bool(self._raw.flow_controlled())

    def close(self) -> None:
        """Close the stream; emits CANCEL to the server."""
        self._done = True
        try:
            self._raw.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# TypedClientStreamCall + TypedRequestStream (S2-C1).
#
# Client-streaming: caller pushes typed requests via ``send``,
# then ``finish`` awaits a single terminal response.
#
# Cancellation contract: ``opts['cancel']`` (a ``Cancellable``)
# is honored end-to-end via the substrate's per-mesh
# CancelRegistry — calling ``.cancel()`` short-circuits the
# in-flight call's ``select!`` arm to ``RpcError::Cancelled`` and
# the dropped future emits CANCEL on the wire. ``close()`` remains
# the explicit-drop surface and is complementary to the cancel
# token.
# ---------------------------------------------------------------------------


class TypedClientStreamCall:
    """Typed client-streaming call handle. Push typed requests via
    :meth:`send`, then :meth:`finish` to await the terminal
    response. Supports the context-manager protocol so a ``with``
    block closes the call on exit.

    Encoding failures on :meth:`send` raise :class:`RpcCodecError`
    BEFORE the chunk hits the wire; decode failure on the
    terminal response surfaces similarly.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    @property
    def raw(self) -> Any:
        """Underlying raw ``ClientStreamCall`` (bytes-level surface)."""
        return self._raw

    def send(self, value: Any) -> None:
        """Encode ``value`` as JSON and push it as one request
        chunk. Raises :class:`RpcCodecError` on encode failure;
        the chunk is NOT sent in that case.
        """
        self._raw.send(_json_encode(value))

    def finish(self) -> Any:
        """Close the upload direction and await the terminal
        response. Consumes the call. Returns the decoded
        response; raises :class:`RpcCodecError` on a malformed
        terminal body.
        """
        return _json_decode(self._raw.finish())

    def call_id(self) -> int:
        """Server-assigned ``call_id``."""
        return int(self._raw.call_id())

    def flow_controlled(self) -> bool:
        """``True`` if the call was opened with
        ``request_window_initial``.
        """
        return bool(self._raw.flow_controlled())

    def close(self) -> None:
        """Close without finishing. Fires CANCEL via the SDK's
        Drop. Idempotent; concurrent in-flight :meth:`send`
        awaiting credit observes ``RpcError("send aborted by
        close()")``.
        """
        try:
            self._raw.close()
        except Exception:
            # Best-effort — match TypedRpcStream.close semantics.
            pass

    def __enter__(self) -> "TypedClientStreamCall":
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool:
        self.close()
        return False


class TypedRequestStream:
    """Typed inbound request stream surfaced to client-streaming +
    duplex server handlers. Iterates over decoded chunks until
    EOF (``StopIteration``). Decode failure on a chunk raises
    :class:`RpcCodecError` and marks the stream done so subsequent
    ``next`` returns ``StopIteration``.

    Diagnostic getters (``caller_origin``, ``call_id``,
    ``deadline_ns``, ``headers``) are stable for the lifetime of
    the stream.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw
        self._done = False

    @property
    def raw(self) -> Any:
        """Underlying raw ``RequestStreamRecv``."""
        return self._raw

    @property
    def caller_origin(self) -> int:
        """Caller's peer origin hash (``0`` on loopback)."""
        return int(self._raw.caller_origin)

    @property
    def call_id(self) -> int:
        """Server-assigned ``call_id``."""
        return int(self._raw.call_id)

    @property
    def deadline_ns(self) -> int:
        """Caller's declared deadline as a Unix-nanoseconds absolute
        timestamp; ``0`` means no deadline.
        """
        return int(self._raw.deadline_ns)

    @property
    def headers(self) -> list:
        """Initial-REQUEST headers as ``[(name, bytes)]``."""
        return list(self._raw.headers)

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:
        if self._done:
            raise StopIteration
        try:
            chunk = next(self._raw)
        except StopIteration:
            self._done = True
            raise
        try:
            return _json_decode(chunk)
        except RpcCodecError:
            # Mark done so subsequent next() returns StopIteration
            # — refuse to continue draining a stream whose framing
            # is broken. Mirrors TypedRpcStream's behavior.
            self._done = True
            raise


# ---------------------------------------------------------------------------
# TypedDuplexCall + TypedDuplexSink + TypedDuplexStream +
# TypedResponseSink (S2-C2).
#
# Duplex: caller pushes Reqs and pulls Resps concurrently on a
# single call. ``into_split`` separates the halves for the
# encoder-thread / decoder-thread pattern.
#
# Cancellation contract: same as client-streaming —
# ``opts['cancel']`` is honored end-to-end via the substrate's
# CancelRegistry; ``close()`` remains the explicit-drop surface.
# ---------------------------------------------------------------------------


class TypedDuplexCall:
    """Typed duplex call handle. Push typed requests via
    :meth:`send`, pull typed responses via :meth:`__next__` /
    iteration, or call :meth:`into_split` to peel off independent
    sink + stream halves.

    After :meth:`into_split` returns, the call is consumed —
    subsequent :meth:`send` / :meth:`finish_sending` /
    :meth:`__next__` raise.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw
        self._done = False

    @property
    def raw(self) -> Any:
        """Underlying raw ``DuplexCall``."""
        return self._raw

    def send(self, value: Any) -> None:
        """Encode + push one request chunk."""
        self._raw.send(_json_encode(value))

    def finish_sending(self) -> None:
        """Close the upload direction (emit REQUEST_END)."""
        self._raw.finish_sending()

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:
        """Pull the next decoded response. Raises
        ``StopIteration`` on clean EOF. Decode failure raises
        :class:`RpcCodecError` after closing the underlying
        duplex call.
        """
        if self._done:
            raise StopIteration
        try:
            chunk = next(self._raw)
        except StopIteration:
            self._done = True
            raise
        try:
            return _json_decode(chunk)
        except RpcCodecError:
            self._done = True
            try:
                self._raw.close()
            except Exception:
                pass
            raise

    def into_split(self) -> tuple:
        """Split the duplex into independent typed sink + stream
        halves. After return, this call is consumed — subsequent
        :meth:`send` / :meth:`__next__` raise. CANCEL fires only
        when BOTH split halves drop without observing the
        response stream's terminal frame.

        Returns ``(TypedDuplexSink, TypedDuplexStream)``.
        """
        raw_sink, raw_stream = self._raw.into_split()
        self._done = True
        return TypedDuplexSink(raw_sink), TypedDuplexStream(raw_stream)

    def call_id(self) -> int:
        """Server-assigned ``call_id``."""
        return int(self._raw.call_id())

    def flow_controlled(self) -> bool:
        """``True`` if the call was opened with non-``None``
        ``request_window_initial``. Reports the upload-direction
        flow-control state.
        """
        return bool(self._raw.flow_controlled())

    def close(self) -> None:
        """Close without observing the response terminator. Fires
        CANCEL on the wire. Idempotent.
        """
        self._done = True
        try:
            self._raw.close()
        except Exception:
            pass

    def __enter__(self) -> "TypedDuplexCall":
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool:
        self.close()
        return False


class TypedDuplexSink:
    """Send-half of a typed duplex call after
    :meth:`TypedDuplexCall.into_split`.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    @property
    def raw(self) -> Any:
        """Underlying raw ``DuplexSink``."""
        return self._raw

    def send(self, value: Any) -> None:
        """Encode + push one request chunk."""
        self._raw.send(_json_encode(value))

    def finish(self) -> None:
        """Close the upload direction (emit REQUEST_END)."""
        self._raw.finish()

    def call_id(self) -> int:
        return int(self._raw.call_id())

    def flow_controlled(self) -> bool:
        return bool(self._raw.flow_controlled())

    def close(self) -> None:
        """Close without emitting REQUEST_END. Idempotent."""
        try:
            self._raw.close()
        except Exception:
            pass


class TypedDuplexStream:
    """Receive-half of a typed duplex call after
    :meth:`TypedDuplexCall.into_split`. Iterates over decoded
    responses; decode failure raises :class:`RpcCodecError` and
    closes the underlying stream.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw
        self._done = False

    @property
    def raw(self) -> Any:
        """Underlying raw ``DuplexStream``."""
        return self._raw

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:
        if self._done:
            raise StopIteration
        try:
            chunk = next(self._raw)
        except StopIteration:
            self._done = True
            raise
        try:
            return _json_decode(chunk)
        except RpcCodecError:
            self._done = True
            try:
                self._raw.close()
            except Exception:
                pass
            raise

    def call_id(self) -> int:
        return int(self._raw.call_id())

    def close(self) -> None:
        """Close the stream. Idempotent."""
        self._done = True
        try:
            self._raw.close()
        except Exception:
            pass


class TypedResponseSink:
    """Typed outbound response sink for duplex server handlers.

    Encode failure raises :class:`RpcCodecError` and the chunk is NOT
    sent. Two ways to emit:

    - :meth:`send` never waits. The underlying queue holds 1024 chunks;
      a handler that outruns its caller fills it, and ``send`` then
      DROPS the chunk and returns ``False`` (counted by
      ``streaming_chunks_dropped_total``).
    - :meth:`send_wait` (or ``await`` :meth:`asend_wait` in an
      ``async def`` handler) waits for room instead, so nothing is
      dropped. Returns ``False`` only once the call is gone.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    @property
    def raw(self) -> Any:
        """Underlying raw ``ResponseSinkSend``."""
        return self._raw

    def send(self, value: Any) -> bool:
        """Encode + emit one response chunk without waiting. Returns
        ``True`` if queued; ``False`` if it was dropped (queue full, or
        the call is gone). Raises :class:`RpcCodecError` on encode
        failure.
        """
        return bool(self._raw.send(_json_encode(value)))

    def send_wait(self, value: Any) -> bool:
        """Encode + emit one chunk, waiting for queue room instead of
        dropping it (blocks; GIL released). ``False`` once the call is
        gone. Raises :class:`RpcCodecError` on encode failure.
        """
        return bool(self._raw.send_wait(_json_encode(value)))

    async def asend_wait(self, value: Any) -> bool:
        """:meth:`send_wait` for ``async def`` handlers."""
        return bool(await self._raw.asend_wait(_json_encode(value)))


# ---------------------------------------------------------------------------
# TypedMeshRpc — public typed wrapper.
# ---------------------------------------------------------------------------


class TypedMeshRpc:
    """Typed wrapper around the raw ``MeshRpc`` pyclass. JSON
    encode / decode happens at the binding boundary so user code
    works with plain Python objects (dicts, lists, strings, etc.).

    Constructed via :meth:`from_mesh` (or directly via
    ``TypedMeshRpc(MeshRpc(net_mesh))``). Resilience helpers
    (``call_with_retry``, ``call_with_hedge_to``) are methods on
    this class.
    """

    def __init__(self, raw: Any) -> None:
        # `raw` is duck-typed: it must expose `serve` / `call` /
        # `call_service` / `call_streaming` / `find_service_nodes`.
        # The native `_RawMeshRpc` satisfies this; tests can pass a
        # stub. We deliberately don't gate on `_RawMeshRpc is None`
        # here so a non-cortex build can still drive the wrapper
        # against test stubs.
        self._raw = raw

    @classmethod
    def from_mesh(cls, mesh: Any) -> "TypedMeshRpc":
        """Build a TypedMeshRpc against an existing ``NetMesh``."""
        if _RawMeshRpc is None:
            raise RuntimeError(
                "net._net.MeshRpc unavailable — did the wheel get built "
                "without the cortex feature?"
            )
        return cls(_RawMeshRpc(mesh))

    @property
    def raw(self) -> _RawMeshRpc:
        """Underlying raw ``MeshRpc`` (bytes-level surface)."""
        return self._raw

    # ---- serve --------------------------------------------------------------

    def serve(
        self,
        service: str,
        handler: Callable[[Any], Any],
        *,
        check_requests: bool = False,
        check_replies: bool = False,
    ) -> ServeHandle:
        """Register a typed handler. ``handler`` receives a
        decoded request and returns a response (which gets JSON-
        encoded back to the wire).

        ``check_requests`` / ``check_replies`` check bodies against the
        description this node declared for ``service``
        (:meth:`describe_service`, which must come first): each request
        before the handler runs, each reply before it is sent. A request
        that fails is answered with status ``0x8002`` and the handler does
        not run; a reply that fails is withheld and answered with
        ``0x8003``. Raises, registering nothing, when the service is not
        described, its description names a codec other than JSON, or it
        has no schema for a direction asked for.

        Decode failures on the request surface to the caller as a
        canonical typed-bad-request: status
        ``NRPC_TYPED_BAD_REQUEST`` (``0x8000``), JSON body
        ``{"error": "invalid_request", "detail": ...}``. This
        matches the Rust integration test contract pinned in
        ``tests/integration_nrpc_cross_lang.rs`` and the cross-
        binding fixture under
        ``tests/cross_lang_nrpc/golden_vectors.json``. Other
        handler-raised exceptions still map to
        ``RpcStatus::Internal``; raise ``RpcAppError(status, body)``
        explicitly to surface a custom application status.
        """

        def _wrapped(req_bytes: bytes) -> bytes:
            req = _decode_request_or_app_error(req_bytes)
            resp = handler(req)
            return _json_encode(resp)

        return self._raw.serve(
            service, _wrapped, **_serve_checks(check_requests, check_replies)
        )

    # ---- call ---------------------------------------------------------------

    def call(
        self,
        target_node_id: int,
        service: str,
        request: Any,
        opts: Optional[dict] = None,
    ) -> Any:
        """Direct-addressed typed call. Returns the decoded
        response; raises an ``RpcError`` subclass on failure.
        """
        req_bytes = _json_encode(request)
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        resp_bytes = self._raw.call(target_node_id, service, req_bytes, opts)
        check_reply(resp_bytes)
        return _json_decode(resp_bytes)

    def call_service(
        self,
        service: str,
        request: Any,
        opts: Optional[dict] = None,
    ) -> Any:
        """Service-discovery typed call."""
        req_bytes = _json_encode(request)
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        resp_bytes = self._raw.call_service(service, req_bytes, opts)
        check_reply(resp_bytes)
        return _json_decode(resp_bytes)

    def call_streaming(
        self,
        target_node_id: int,
        service: str,
        request: Any,
        opts: Optional[dict] = None,
    ) -> TypedRpcStream:
        """Open a typed streaming call. Returns a
        :class:`TypedRpcStream` that yields decoded values until
        EOF (StopIteration) or a terminal error.
        """
        req_bytes = _json_encode(request)
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        raw = self._raw.call_streaming(target_node_id, service, req_bytes, opts)
        return TypedRpcStream(raw, check_reply)

    def call_service_streaming(
        self,
        service: str,
        request: Any,
        opts: Optional[dict] = None,
    ) -> TypedRpcStream:
        """Capability-routed typed streaming call. Mirrors
        :meth:`call_service` for target resolution + cap-auth gate;
        mirrors :meth:`call_streaming` for the iterator shape.

        Used by :func:`net.tool.call_tool_streaming` for streaming
        tool invocations.
        """
        req_bytes = _json_encode(request)
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        raw = self._raw.call_service_streaming(service, req_bytes, opts)
        return TypedRpcStream(raw, check_reply)

    def find_service_nodes(self, service: str) -> list[int]:
        """All node ids advertising ``nrpc:<service>``."""
        return list(self._raw.find_service_nodes(service))

    def service_validator(self, node_id: int, service: str) -> Any:
        """A :class:`net.ServiceValidator` compiled from what ``node_id``
        announced about its ``service``, to pass as
        ``opts["validate"]["validator"]`` on calls to it. Compile it once
        and keep it.

        Raises when that node is not known to announce the service, or
        when what is held of its description is not whole yet: checking
        against half a description would pass bodies the whole one
        rejects.
        """
        return self._raw.service_validator(node_id, service)

    def describe_service(
        self,
        service: str,
        *,
        input_schema: Optional[str] = None,
        output_schema: Optional[str] = None,
        codec: Optional[str] = "json",
        contract: Optional[str] = None,
    ) -> Any:
        """Declare what ``service`` says about itself: its request and
        response schemas (JSON Schema, as text), its codec and a contract
        version. A peer that discovers the service can then read them
        without sharing this provider's types.

        The description is announced while the service is served publicly,
        until ``close()`` on the returned handle or the mesh's
        ``shutdown()``. Describing and serving are independent, and either
        may come first. Handlers registered through :meth:`serve` speak
        JSON, so ``codec`` defaults to ``"json"`` here; pass ``None`` to
        leave it undeclared.

        A description is this provider's claim: nothing checks a request
        or a reply against it. Raises ``RpcError`` when it is malformed,
        over a limit, a duplicate, or would make this node's announcement
        unsendable.
        """
        return self._raw.describe_service(
            service,
            input_schema=input_schema,
            output_schema=output_schema,
            codec=codec,
            contract=contract,
        )

    def service_descriptor(
        self, node_id: int, service: str
    ) -> Optional[dict[str, Any]]:
        """What ``node_id`` announces about its ``service``, or ``None``
        when it is not known to announce the service at all.

        The dict holds ``input_schema``, ``output_schema``, ``codec``,
        ``contract`` and ``fingerprint`` (each ``None`` when undeclared)
        and ``whole``: whether the announced fingerprint matches the
        announced schemas, which is ``False`` while part of the
        description has not arrived yet. A claim, not a guarantee.
        """
        return self._raw.service_descriptor(node_id, service)

    def service_descriptors(
        self, service: str
    ) -> list[tuple[int, dict[str, Any]]]:
        """What each provider of ``service`` announces about it, by node
        id. Providers that disagree are reported as they are."""
        return list(self._raw.service_descriptors(service))

    def node_services(self, node_id: int) -> list[tuple[str, dict[str, Any]]]:
        """Every service ``node_id`` announces, by name, with what each
        declares."""
        return list(self._raw.node_services(node_id))

    # ---- client-streaming (S2-C1) -------------------------------------------

    def call_client_stream(
        self,
        target_node_id: int,
        service: str,
        opts: Optional[dict] = None,
    ) -> "TypedClientStreamCall":
        """Open a typed client-streaming call. Returns a
        :class:`TypedClientStreamCall` — push typed requests via
        :meth:`send`, then :meth:`finish` to drain the terminal
        response.

        Cancellation: pass ``opts['cancel']`` (a :class:`Cancellable`)
        to enable substrate-level cancellation — calling
        ``cancel.cancel()`` short-circuits the in-flight call's
        ``select!`` arm to ``RpcError::Cancelled`` and the dropped
        future emits CANCEL on the wire. ``typed_call.close()``
        remains the explicit-drop surface.
        """
        _refuse_validation(opts, "call_client_stream")
        raw_call = self._raw.call_client_stream(target_node_id, service, opts)
        return TypedClientStreamCall(raw_call)

    def serve_client_stream(
        self,
        service: str,
        handler: Callable[["TypedRequestStream"], Any],
    ) -> ServeHandle:
        """Register a typed client-streaming handler. ``handler``
        receives a :class:`TypedRequestStream` (auto-decodes each
        inbound chunk) and returns the terminal response
        ``Resp`` (which gets JSON-encoded back to the wire).

        Decode failure on a chunk surfaces from
        ``stream.__next__`` as :class:`RpcCodecError`. The
        handler MAY catch and skip; letting the exception
        propagate surfaces to the caller as
        ``RpcStatus::Internal``. Raise
        ``RpcAppError(NRPC_TYPED_BAD_REQUEST, body)`` to surface
        a typed bad-request status code instead.
        """

        def _wrapped(raw_stream: Any) -> bytes:
            typed_stream = TypedRequestStream(raw_stream)
            resp = handler(typed_stream)
            return _json_encode(resp)

        return self._raw.serve_client_stream(service, _wrapped)

    # ---- duplex (S2-C2) -----------------------------------------------------

    def call_duplex(
        self,
        target_node_id: int,
        service: str,
        opts: Optional[dict] = None,
    ) -> "TypedDuplexCall":
        """Open a typed duplex call. Returns a
        :class:`TypedDuplexCall` — push typed requests via
        :meth:`TypedDuplexCall.send`, pull typed responses via
        iteration, or :meth:`TypedDuplexCall.into_split` to
        separate the halves.

        Cancellation: pass ``opts['cancel']`` (a :class:`Cancellable`)
        to enable substrate-level cancellation; same end-to-end
        semantics as client-streaming. ``typed_call.close()``
        remains the explicit-drop surface.
        """
        _refuse_validation(opts, "call_duplex")
        raw_call = self._raw.call_duplex(target_node_id, service, opts)
        return TypedDuplexCall(raw_call)

    def serve_duplex(
        self,
        service: str,
        handler: Callable[["TypedRequestStream", "TypedResponseSink"], None],
    ) -> ServeHandle:
        """Register a typed duplex handler. ``handler`` signature
        is ``(stream: TypedRequestStream, sink: TypedResponseSink) -> None``:
        drain inbound chunks from ``stream``, emit response chunks
        via ``sink.send(value)``. Handler return is ``None``; the
        substrate emits the terminal frame automatically.

        Raise ``RpcAppError(code, body)`` to surface a typed
        Application status.
        """

        def _wrapped(raw_stream: Any, raw_sink: Any) -> None:
            typed_stream = TypedRequestStream(raw_stream)
            typed_sink = TypedResponseSink(raw_sink)
            handler(typed_stream, typed_sink)

        return self._raw.serve_duplex(service, _wrapped)

    def serve_streaming(
        self,
        service: str,
        handler: Callable[[Any, "TypedResponseSink"], None],
        *,
        check_requests: bool = False,
        check_replies: bool = False,
    ) -> ServeHandle:
        """Register a typed server-streaming handler. ``handler``
        signature is ``(req: Any, sink: TypedResponseSink) -> None``:
        the request is JSON-decoded once before the call; emit
        response chunks via ``sink.send(value)``. Handler return
        is ``None``; the substrate emits the terminal frame
        automatically.

        Used under :func:`net.tool.serve_tool_streaming` to expose
        ToolEvent-emitting handlers.

        Raise ``RpcAppError(code, body)`` to surface a typed
        Application status.

        ``check_requests`` / ``check_replies`` check the request and
        every item against the description this node declared for
        ``service``, as on :meth:`serve`. The response schema describes
        one item: the first item that fails is withheld with every item
        after it (``sink.send`` reports ``False``), and the stream ends
        with status ``0x8003``.
        """

        def _wrapped(raw_req: bytes, raw_sink: Any) -> None:
            req = _json_decode(raw_req)
            typed_sink = TypedResponseSink(raw_sink)
            handler(req, typed_sink)

        return self._raw.serve_streaming(
            service, _wrapped, **_serve_checks(check_requests, check_replies)
        )

    # ---- observer + metrics (S2-C3) -----------------------------------------

    def set_observer(
        self,
        observer: Optional[Callable[[RpcCallEvent], None]],
    ) -> None:
        """Install (pass a callable) or clear (pass ``None``) the
        caller-side nRPC observer. The callable fires once per
        completed outbound RPC with a decoded
        :class:`RpcCallEvent` — the tagged-union ``status`` is
        reconstructed from the pyo3 POD's flat ``status_kind`` /
        ``status_message`` fields.

        **Callback contract (locked decision #1).** The callable
        fires from a tokio blocking-pool worker; the substrate
        dispatch thread enqueues + returns immediately, so GIL
        acquisition never blocks the hot path. Exceptions raised
        by the observer are silently swallowed — observers must
        not influence the in-flight call.

        Callbacks must be cheap: push events into a
        :class:`queue.Queue` for slow consumers; do not do
        per-event work inline. Bounded queueing + drop-counters
        are a deliberate post-v1 follow-up.

        v1 emits only ``direction == "outbound"`` events; the
        server-side hook is a planned follow-up.
        """
        if observer is None:
            self._raw.set_observer(None)
            return

        def _wrapped(raw_evt: Any) -> None:
            observer(_raw_event_to_typed(raw_evt))

        self._raw.set_observer(_wrapped)

    def metrics_snapshot(self) -> RpcMetricsSnapshot:
        """Snapshot the per-service nRPC metrics registry. Cheap
        — one DashMap iteration on the substrate side. Safe to
        call on every Prometheus scrape. Returns a frozen
        :class:`RpcMetricsSnapshot` dataclass.
        """
        return _raw_metrics_snapshot_to_typed(self._raw.metrics_snapshot())

    # ---- resilience ---------------------------------------------------------

    def call_with_retry(
        self,
        target_node_id: int,
        service: str,
        request: Any,
        policy: "RetryPolicy",
        opts: Optional[dict] = None,
    ) -> Any:
        """Direct-addressed typed call with retry. Encodes the
        request once and reuses the bytes across attempts.

        ``opts["validate"]`` applies as on :meth:`call`. The request is
        checked once, before the first attempt: one that fails is not
        sent, and is not retried. The reply that ends the retries is
        checked before it is returned.
        """
        req_bytes = _json_encode(request)
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        resp_bytes = run_retry(
            policy,
            lambda: self._raw.call(target_node_id, service, req_bytes, opts),
        )
        check_reply(resp_bytes)
        return _json_decode(resp_bytes)

    def call_with_hedge_to(
        self,
        targets: Sequence[int],
        service: str,
        request: Any,
        policy: "HedgePolicy",
        opts: Optional[dict] = None,
    ) -> Any:
        """Hedge typed call across the listed targets. First reply
        wins; if every target fails, the surfaced error is the
        primary's (target index 0) for stable diagnostics.

        The calls still out when one answers are cancelled, unless
        ``opts`` carries a ``cancel`` or ``cancel_token``: the caller's
        own stays the caller's.
        """
        req_bytes = _json_encode(request)
        # `opts["validate"]` applies as on `call`: the request is checked
        # before any target is called, and the winning reply before it is
        # returned.
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        own_cancel = opts is not None and (
            opts.get("cancel") is not None or opts.get("cancel_token") is not None
        )

        def call(target: int, cancel: Any) -> Any:
            call_opts = opts
            if cancel is not None and not own_cancel:
                call_opts = {**(opts or {}), "cancel": cancel}
            return self._raw.call(target, service, req_bytes, call_opts)

        resp_bytes = _race_hedge(policy, list(targets), call)
        check_reply(resp_bytes)
        return _json_decode(resp_bytes)


# ---------------------------------------------------------------------------
# Default retry / breaker predicates — mirror Rust SDK's
# default_retryable. Detection uses ``type(err).__name__`` (a
# runtime string) so it survives any future class-identity edge
# cases between the binding and user code.
# ---------------------------------------------------------------------------

_STATUS_INTERNAL = 0x0006
_STATUS_BACKPRESSURE = 0x0004
_STATUS_TIMEOUT = 0x0003


# Tolerates both ``status=0x...`` (the canonical Rust binding form
# emitted by ``rpc_error_to_pyerr``) and the legacy ``status 0x...``
# / ``status0x...`` shapes a future formatter change might produce.
# Matched in the cross-binding compat suite — see
# ``tests/test_cross_lang_compat.py::_parse_status``.
_STATUS_PATTERN = "status\\s*=?\\s*0x([0-9a-fA-F]+)"


def _parse_status_from_message(msg: str) -> Optional[int]:
    """Best-effort parse of ``status=0xNNNN`` from an
    ``RpcServerError`` message. Returns ``None`` if no match.

    The Rust formatter at ``bindings/python/src/mesh_rpc.rs::
    rpc_error_to_pyerr`` is the authoritative spec — a parse miss
    here means the formatter has drifted from `_STATUS_PATTERN`.
    ``default_retryable`` treats a parse miss as a conservative
    retry (P14): worst-case the caller burns a retry on a
    non-retryable status, better than silently disabling retry
    for every ServerError after a formatter typo. The Rust-side
    unit test at ``mesh_rpc.rs::tests::server_error_message_*``
    catches formatter regressions.
    """
    import re

    m = re.search(_STATUS_PATTERN, msg)
    return int(m.group(1), 16) if m else None


# Stable nRPC error-message prefix shared with the Node and Go
# bindings: every error message produced by the Rust binding starts
# with ``nrpc:<kind>:`` (see ``bindings/python/src/mesh_rpc.rs::
# rpc_error_to_pyerr``). The set of kinds is fixed by the cross-
# binding contract.
_NRPC_PREFIX = "nrpc:"
_NRPC_KINDS = frozenset({
    "no_route",
    "timeout",
    "server_error",
    "transport",
    "codec_encode",
    "codec_decode",
    "breaker_open",
    "cancelled",
    "capability_denied",
})


def classify_error(exc: BaseException) -> Optional[str]:
    """Extract the nRPC error kind from a caught exception's message.

    Returns one of the canonical kind strings (``"no_route"``,
    ``"timeout"``, ``"server_error"``, ``"transport"``,
    ``"codec_encode"``, ``"codec_decode"``, ``"breaker_open"``) or
    ``None`` when the message doesn't carry an ``nrpc:`` prefix.

    Useful for fallback paths where ``isinstance`` discrimination
    is awkward — e.g. when the native module wasn't built and every
    typed exception alias collapses to plain ``Exception``::

        try:
            rpc.call(...)
        except Exception as e:
            kind = classify_error(e)
            if kind == "no_route":
                ...
            elif kind == "timeout":
                ...

    Mirrors the Node binding's ``classifyError`` in
    ``bindings/node/errors.js``.
    """
    msg = str(exc)
    if not msg.startswith(_NRPC_PREFIX):
        return None
    body = msg[len(_NRPC_PREFIX) :]
    colon = body.find(":")
    if colon == -1:
        return None
    kind = body[:colon].strip()
    return kind if kind in _NRPC_KINDS else None


def default_retryable(err: BaseException) -> bool:
    """Default predicate for ``RetryPolicy``. Retries Timeout,
    Transport, and ServerError(Internal/Backpressure/Timeout).
    Skips NoRoute and Codec failures (caller-fixable / terminal),
    plus application errors (status >= 0x8000), and any ServerError
    whose ``handler_ran`` is true: only the reply was lost, and a
    retry would run the handler again.
    """
    return not getattr(err, "handler_ran", False) and _is_transient(err)


def _is_transient(err: BaseException) -> bool:
    """The errors that say the provider or the way to it is in trouble,
    whether or not the call may be repeated.
    """
    if err is None:
        return False
    name = type(err).__name__
    # CapabilityDeniedError is a signed policy verdict from the
    # target — retry can't change it until the target publishes a
    # more permissive announcement. Treat as terminal.
    if name in (
        "RpcNoRouteError",
        "RpcCodecError",
        "RpcCancelledError",
        "RpcCapabilityDeniedError",
    ):
        return False
    if name in ("RpcTimeoutError", "RpcTransportError"):
        return True
    if name == "RpcServerError":
        status = _parse_status_from_message(str(err))
        if status is None:
            # P14: parse miss means the Rust formatter has drifted.
            # Default to "retry" — same as the Rust default for the
            # common server-error statuses (Internal/Backpressure/
            # Timeout). Fail-open is safer than silent fail-closed.
            import warnings

            warnings.warn(
                "default_retryable: could not parse status from "
                f"RpcServerError message {str(err)!r}; assuming "
                "retryable (Rust formatter spec drifted?)",
                RuntimeWarning,
                stacklevel=3,
            )
            return True
        return status in (_STATUS_INTERNAL, _STATUS_BACKPRESSURE, _STATUS_TIMEOUT)
    return False


def default_breaker_failure(err: BaseException) -> bool:
    """Default predicate for ``CircuitBreaker``. Same shape as
    ``default_retryable`` — counts transient infrastructure
    failures, skips application errors and codec/no-route faults —
    but also counts those it would retry had the handler not already
    run: they still say the provider is in trouble.
    """
    return _is_transient(err)


# ---------------------------------------------------------------------------
# AsyncTypedMeshRpc — public typed wrapper, async sibling of
# TypedMeshRpc. Same JSON encode / decode at the boundary; methods
# return awaitables that integrate with asyncio.
#
# Cancellation: opts['cancel'] and opts['cancel_token'] pass
# straight through to the raw AsyncMeshRpc layer (which already
# wires them to the substrate cancel registry); asyncio
# task.cancel() likewise propagates via the await_with_cancel
# bridge installed on every awaitable method at the raw layer.
# ---------------------------------------------------------------------------


class AsyncTypedMeshRpc:
    """Async typed wrapper around the raw ``AsyncMeshRpc`` pyclass.

    Same JSON codec semantics as :class:`TypedMeshRpc`; every
    method that performed I/O on the sync sibling is an
    ``async def`` here, returning an awaitable. Asyncio
    cancellation propagates end-to-end via the substrate's v3
    cancel-registry primitive — `asyncio.wait_for(...)` and
    `task.cancel()` both fire `MeshNode::cancel(token)` and the
    awaitable raises :class:`RpcCancelledError`.

    Constructed via :meth:`from_mesh` (or directly via
    ``AsyncTypedMeshRpc(AsyncMeshRpc(net_mesh))``). Shares the
    underlying ``MeshNode`` with any sibling :class:`TypedMeshRpc`
    or :class:`MeshRpc` constructed against the same ``NetMesh``,
    so servers registered on one are callable from another.

    Sync equivalent: :class:`TypedMeshRpc`.
    """

    def __init__(self, raw: Any) -> None:
        # `raw` is duck-typed: it must expose async `call` /
        # `call_service` / `call_streaming` / `call_client_stream` /
        # `call_duplex` and sync `find_service_nodes`. The native
        # `_RawAsyncMeshRpc` satisfies this; tests can pass a stub.
        self._raw = raw

    @classmethod
    def from_mesh(cls, mesh: Any) -> "AsyncTypedMeshRpc":
        """Build an AsyncTypedMeshRpc against an existing ``NetMesh``."""
        if _RawAsyncMeshRpc is None:
            raise RuntimeError(
                "net._net.AsyncMeshRpc unavailable — did the wheel get built "
                "without the cortex feature?"
            )
        return cls(_RawAsyncMeshRpc(mesh))

    @property
    def raw(self) -> Any:
        """Underlying raw ``AsyncMeshRpc`` (bytes-level surface)."""
        return self._raw

    # ---- serve --------------------------------------------------------------

    def serve(
        self,
        service: str,
        handler: Callable[[Any], Any],
        *,
        check_requests: bool = False,
        check_replies: bool = False,
    ) -> ServeHandle:
        """Register a typed handler. Accepts EITHER a sync
        ``def handler(req) -> resp`` OR an
        ``async def handler(req) -> resp`` — async handlers run as
        coroutines on the substrate's tokio runtime via the raw
        :meth:`AsyncMeshRpc.serve` coroutine-driving path; sync
        handlers stay on the spawn_blocking path.

        Decode failures on the request surface to the caller as
        ``NRPC_TYPED_BAD_REQUEST`` (``0x8000``) with body
        ``{"error": "invalid_request", "detail": ...}`` — same
        canonical-bad-request contract as :meth:`TypedMeshRpc.serve`.

        ``check_requests`` / ``check_replies`` work as on
        :meth:`TypedMeshRpc.serve`.

        Sync equivalent: :meth:`TypedMeshRpc.serve`.
        """
        checks = _serve_checks(check_requests, check_replies)
        if inspect.iscoroutinefunction(handler):

            async def _wrapped(req_bytes: bytes) -> bytes:
                req = _decode_request_or_app_error(req_bytes)
                resp = await handler(req)
                return _json_encode(resp)

            return self._raw.serve(service, _wrapped, **checks)

        def _wrapped_sync(req_bytes: bytes) -> bytes:
            req = _decode_request_or_app_error(req_bytes)
            resp = handler(req)
            return _json_encode(resp)

        return self._raw.serve(service, _wrapped_sync, **checks)

    def serve_streaming(
        self,
        service: str,
        handler: Callable[[Any, "TypedResponseSink"], Any],
        *,
        check_requests: bool = False,
        check_replies: bool = False,
    ) -> ServeHandle:
        """Register a typed server-streaming handler. Accepts EITHER
        a sync ``def handler(req, sink) -> None`` OR an
        ``async def handler(req, sink) -> None``.

        The request is JSON-decoded once; emit response chunks via
        ``sink.send(value)``. Substrate emits the terminal frame at
        handler-return / coroutine-resolution. Raise
        ``RpcAppError(code, body)`` to surface a typed Application
        status.

        ``check_requests`` / ``check_replies`` work as on
        :meth:`TypedMeshRpc.serve_streaming`.

        Sync equivalent: :meth:`TypedMeshRpc.serve_streaming`.
        """
        checks = _serve_checks(check_requests, check_replies)
        if inspect.iscoroutinefunction(handler):

            async def _wrapped_async(raw_req: bytes, raw_sink: Any) -> None:
                req = _json_decode(raw_req)
                typed_sink = TypedResponseSink(raw_sink)
                await handler(req, typed_sink)

            return self._raw.serve_streaming(service, _wrapped_async, **checks)

        def _wrapped_sync(raw_req: bytes, raw_sink: Any) -> None:
            req = _json_decode(raw_req)
            typed_sink = TypedResponseSink(raw_sink)
            handler(req, typed_sink)

        return self._raw.serve_streaming(service, _wrapped_sync, **checks)

    # ---- call ---------------------------------------------------------------

    async def call(
        self,
        target_node_id: int,
        service: str,
        request: Any,
        opts: Optional[dict] = None,
    ) -> Any:
        """Direct-addressed typed call. Awaits the response, decodes
        the body, returns the typed value. Raises an
        :class:`RpcError` subclass on failure.

        Sync equivalent: :meth:`TypedMeshRpc.call`.
        """
        req_bytes = _json_encode(request)
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        resp_bytes = await self._raw.call(target_node_id, service, req_bytes, opts)
        check_reply(resp_bytes)
        return _json_decode(resp_bytes)

    async def call_service(
        self,
        service: str,
        request: Any,
        opts: Optional[dict] = None,
    ) -> Any:
        """Service-discovery typed call. Resolves ``service`` via
        the local capability index + routing policy, awaits.

        Sync equivalent: :meth:`TypedMeshRpc.call_service`.
        """
        req_bytes = _json_encode(request)
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        resp_bytes = await self._raw.call_service(service, req_bytes, opts)
        check_reply(resp_bytes)
        return _json_decode(resp_bytes)

    def find_service_nodes(self, service: str) -> list[int]:
        """All node ids advertising ``nrpc:<service>``. Sync — local
        lookup, no I/O. Identical to
        :meth:`TypedMeshRpc.find_service_nodes`.
        """
        return self._raw.find_service_nodes(service)

    def service_validator(self, node_id: int, service: str) -> Any:
        """A :class:`net.ServiceValidator` compiled from what ``node_id``
        announced about its ``service``, to pass as
        ``opts["validate"]["validator"]`` on calls to it. Compile it once
        and keep it.

        Raises when that node is not known to announce the service, or
        when what is held of its description is not whole yet: checking
        against half a description would pass bodies the whole one
        rejects.
        """
        return self._raw.service_validator(node_id, service)

    def describe_service(
        self,
        service: str,
        *,
        input_schema: Optional[str] = None,
        output_schema: Optional[str] = None,
        codec: Optional[str] = "json",
        contract: Optional[str] = None,
    ) -> Any:
        """Declare what ``service`` says about itself: its request and
        response schemas (JSON Schema, as text), its codec and a contract
        version. A peer that discovers the service can then read them
        without sharing this provider's types.

        The description is announced while the service is served publicly,
        until ``close()`` on the returned handle or the mesh's
        ``shutdown()``. Describing and serving are independent, and either
        may come first. Handlers registered through :meth:`serve` speak
        JSON, so ``codec`` defaults to ``"json"`` here; pass ``None`` to
        leave it undeclared.

        A description is this provider's claim: nothing checks a request
        or a reply against it. Raises ``RpcError`` when it is malformed,
        over a limit, a duplicate, or would make this node's announcement
        unsendable.
        """
        return self._raw.describe_service(
            service,
            input_schema=input_schema,
            output_schema=output_schema,
            codec=codec,
            contract=contract,
        )

    def service_descriptor(
        self, node_id: int, service: str
    ) -> Optional[dict[str, Any]]:
        """What ``node_id`` announces about its ``service``, or ``None``
        when it is not known to announce the service at all.

        The dict holds ``input_schema``, ``output_schema``, ``codec``,
        ``contract`` and ``fingerprint`` (each ``None`` when undeclared)
        and ``whole``: whether the announced fingerprint matches the
        announced schemas, which is ``False`` while part of the
        description has not arrived yet. A claim, not a guarantee.
        """
        return self._raw.service_descriptor(node_id, service)

    def service_descriptors(
        self, service: str
    ) -> list[tuple[int, dict[str, Any]]]:
        """What each provider of ``service`` announces about it, by node
        id. Providers that disagree are reported as they are."""
        return list(self._raw.service_descriptors(service))

    def node_services(self, node_id: int) -> list[tuple[str, dict[str, Any]]]:
        """Every service ``node_id`` announces, by name, with what each
        declares."""
        return list(self._raw.node_services(node_id))

    # ---- duplex (call_duplex) ---------------------------------------------

    async def call_duplex(
        self,
        target_node_id: int,
        service: str,
        opts: Optional[dict] = None,
    ) -> "AsyncTypedDuplexCall":
        """Open a typed duplex call. Awaits construction; the
        returned :class:`AsyncTypedDuplexCall` exposes both
        ``await send(value)`` and ``async for resp in call`` plus
        ``await call.into_split()`` for independent sink + stream
        halves.

        Sync equivalent: :meth:`TypedMeshRpc.call_duplex`.
        """
        _refuse_validation(opts, "call_duplex")
        raw_call = await self._raw.call_duplex(target_node_id, service, opts)
        return AsyncTypedDuplexCall(raw_call)

    # ---- client-streaming (call_client_stream) -----------------------------

    async def call_client_stream(
        self,
        target_node_id: int,
        service: str,
        opts: Optional[dict] = None,
    ) -> "AsyncTypedClientStreamCall":
        """Open a typed client-streaming call. Awaits construction
        of the inner :class:`AsyncTypedClientStreamCall` — push
        chunks with ``await call.send(value)``, then
        ``await call.finish()`` to drain the terminal response.

        Sync equivalent: :meth:`TypedMeshRpc.call_client_stream`.
        """
        _refuse_validation(opts, "call_client_stream")
        raw_call = await self._raw.call_client_stream(target_node_id, service, opts)
        return AsyncTypedClientStreamCall(raw_call)

    # ---- streaming-response (call_streaming) -------------------------------

    async def call_streaming(
        self,
        target_node_id: int,
        service: str,
        request: Any,
        opts: Optional[dict] = None,
    ) -> "AsyncTypedRpcStream":
        """Open a typed streaming-response call. Awaits the stream
        construction; the returned :class:`AsyncTypedRpcStream`
        decodes each chunk on `async for`. Asyncio task-cancel
        mid-stream tears down the substrate-side pending entry
        cleanly via the cancel-registry.

        Sync equivalent: :meth:`TypedMeshRpc.call_streaming`.
        """
        req_bytes = _json_encode(request)
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        raw_stream = await self._raw.call_streaming(
            target_node_id, service, req_bytes, opts
        )
        return AsyncTypedRpcStream(raw_stream, check_reply)

    async def call_service_streaming(
        self,
        service: str,
        request: Any,
        opts: Optional[dict] = None,
    ) -> "AsyncTypedRpcStream":
        """Capability-routed typed streaming call. Mirrors
        :meth:`call_service` for target resolution + cap-auth gate;
        mirrors :meth:`call_streaming` for the chunk-iterator
        return shape.

        Used by :func:`net.tool.call_tool_streaming_async` for
        streaming tool invocations.

        Sync equivalent: :meth:`TypedMeshRpc.call_service_streaming`.
        """
        req_bytes = _json_encode(request)
        opts, check_request, check_reply = _call_checks(opts)
        check_request(req_bytes)
        raw_stream = await self._raw.call_service_streaming(service, req_bytes, opts)
        return AsyncTypedRpcStream(raw_stream, check_reply)


class AsyncTypedRpcStream:
    """Async typed iterator over a streaming RPC. Each
    ``async for`` step yields a decoded Python object. Raises
    :class:`RpcCodecError` on a malformed chunk and closes the
    underlying stream.

    Sync equivalent: :class:`TypedRpcStream`.
    """

    def __init__(
        self, raw: Any, check: Callable[[bytes], None] = _no_check
    ) -> None:
        self._raw = raw
        self._done = False
        self._check = check

    def __aiter__(self) -> "AsyncTypedRpcStream":
        return self

    async def __anext__(self) -> Any:
        if self._done:
            raise StopAsyncIteration
        try:
            chunk = await self._raw.__anext__()
        except StopAsyncIteration:
            self._done = True
            raise
        try:
            self._check(chunk)
            return _json_decode(chunk)
        except RpcCodecError:
            self._done = True
            try:
                self._raw.close()
            except Exception:
                # Best-effort — don't mask the original codec error.
                pass
            raise

    def grant(self, n: int) -> None:
        """Grant ``n`` flow-control credits to the server pump."""
        self._raw.grant(n)

    def flow_controlled(self) -> bool:
        """``True`` if the call set ``stream_window_initial``."""
        return bool(self._raw.flow_controlled())

    def close(self) -> None:
        """Sync close; emits CANCEL to the server. Idempotent."""
        self._done = True
        try:
            self._raw.close()
        except Exception:
            pass

    async def aclose(self) -> None:
        """Async alias for :meth:`close`."""
        self.close()


class AsyncTypedClientStreamCall:
    """Async typed client-streaming call handle. Push typed
    requests via ``await call.send(value)``, then
    ``await call.finish()`` to drain the terminal response.

    Encoding failures on :meth:`send` raise :class:`RpcCodecError`
    BEFORE the chunk hits the wire; decode failure on the
    terminal response surfaces similarly. Supports
    ``async with`` so the call closes on scope exit.

    Sync equivalent: :class:`TypedClientStreamCall`.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    @property
    def raw(self) -> Any:
        """Underlying raw ``AsyncClientStreamCall`` (bytes-level surface)."""
        return self._raw

    async def send(self, value: Any) -> None:
        """Encode ``value`` as JSON and push it as one request
        chunk. Raises :class:`RpcCodecError` on encode failure
        BEFORE the chunk hits the wire.
        """
        await self._raw.send(_json_encode(value))

    async def finish(self) -> Any:
        """Close the upload direction and await the terminal
        response. Consumes the call.
        """
        return _json_decode(await self._raw.finish())

    def call_id(self) -> int:
        """Server-assigned ``call_id``."""
        return int(self._raw.call_id())

    def flow_controlled(self) -> bool:
        """``True`` if the call was opened with ``request_window_initial``."""
        return bool(self._raw.flow_controlled())

    def close(self) -> None:
        """Sync close. Fires CANCEL via the SDK's Drop. Idempotent."""
        try:
            self._raw.close()
        except Exception:
            pass

    async def aclose(self) -> None:
        """Async alias for :meth:`close`."""
        self.close()

    async def __aenter__(self) -> "AsyncTypedClientStreamCall":
        return self

    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool:
        self.close()
        return False


class AsyncTypedDuplexCall:
    """Async typed duplex call handle. Push typed requests via
    ``await send(value)``, pull typed responses via ``async for
    resp in call:``, or call ``await call.into_split()`` for
    independent sink + stream halves. After :meth:`into_split`
    returns, this call is consumed.

    Sync equivalent: :class:`TypedDuplexCall`.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw
        self._done = False

    @property
    def raw(self) -> Any:
        """Underlying raw ``AsyncDuplexCall``."""
        return self._raw

    async def send(self, value: Any) -> None:
        """Encode + push one request chunk."""
        await self._raw.send(_json_encode(value))

    async def finish_sending(self) -> None:
        """Close the upload direction (emit REQUEST_END). The
        download side stays open for subsequent ``async for``
        pulls.
        """
        await self._raw.finish_sending()

    def __aiter__(self) -> "AsyncTypedDuplexCall":
        return self

    async def __anext__(self) -> Any:
        if self._done:
            raise StopAsyncIteration
        try:
            chunk = await self._raw.__anext__()
        except StopAsyncIteration:
            self._done = True
            raise
        try:
            return _json_decode(chunk)
        except RpcCodecError:
            self._done = True
            try:
                self._raw.close()
            except Exception:
                pass
            raise

    def into_split(self) -> tuple:
        """Split into independent typed sink + stream halves.
        After return, this call is consumed — subsequent
        :meth:`send` / :meth:`__anext__` raise.

        Returns ``(AsyncTypedDuplexSink, AsyncTypedDuplexStream)``.
        """
        raw_sink, raw_stream = self._raw.into_split()
        self._done = True
        return AsyncTypedDuplexSink(raw_sink), AsyncTypedDuplexStream(raw_stream)

    def call_id(self) -> int:
        """Server-assigned ``call_id``."""
        return int(self._raw.call_id())

    def flow_controlled(self) -> bool:
        """``True`` if opened with non-``None`` ``request_window_initial``."""
        return bool(self._raw.flow_controlled())

    def close(self) -> None:
        """Close without observing the response terminator. Fires
        CANCEL on the wire. Idempotent.
        """
        self._done = True
        try:
            self._raw.close()
        except Exception:
            pass

    async def aclose(self) -> None:
        """Async alias for :meth:`close`."""
        self.close()

    async def __aenter__(self) -> "AsyncTypedDuplexCall":
        return self

    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool:
        self.close()
        return False


class AsyncTypedDuplexSink:
    """Send-half of a typed async duplex call after
    :meth:`AsyncTypedDuplexCall.into_split`.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    @property
    def raw(self) -> Any:
        """Underlying raw ``AsyncDuplexSink``."""
        return self._raw

    async def send(self, value: Any) -> None:
        """Encode + push one request chunk."""
        await self._raw.send(_json_encode(value))

    async def finish(self) -> None:
        """Close the upload direction (emit REQUEST_END). Consumes
        the sink — subsequent :meth:`send` raises.
        """
        await self._raw.finish()

    def call_id(self) -> int:
        return int(self._raw.call_id())

    def flow_controlled(self) -> bool:
        return bool(self._raw.flow_controlled())

    def close(self) -> None:
        """Sync close. Idempotent."""
        try:
            self._raw.close()
        except Exception:
            pass

    async def aclose(self) -> None:
        """Async alias for :meth:`close`."""
        self.close()


class AsyncTypedDuplexStream:
    """Receive-half of a typed async duplex call after
    :meth:`AsyncTypedDuplexCall.into_split`. Iterates over decoded
    responses; decode failure raises :class:`RpcCodecError` and
    closes the underlying stream.
    """

    def __init__(self, raw: Any) -> None:
        self._raw = raw
        self._done = False

    @property
    def raw(self) -> Any:
        """Underlying raw ``AsyncDuplexStream``."""
        return self._raw

    def __aiter__(self) -> "AsyncTypedDuplexStream":
        return self

    async def __anext__(self) -> Any:
        if self._done:
            raise StopAsyncIteration
        try:
            chunk = await self._raw.__anext__()
        except StopAsyncIteration:
            self._done = True
            raise
        try:
            return _json_decode(chunk)
        except RpcCodecError:
            self._done = True
            try:
                self._raw.close()
            except Exception:
                pass
            raise

    def call_id(self) -> int:
        return int(self._raw.call_id())

    def close(self) -> None:
        """Sync close. Idempotent."""
        self._done = True
        try:
            self._raw.close()
        except Exception:
            pass

    async def aclose(self) -> None:
        """Async alias for :meth:`close`."""
        self.close()


# ---------------------------------------------------------------------------
# RetryPolicy — mirrors net_sdk::mesh_rpc_resilience::RetryPolicy.
#
# Defaults match the Rust SDK: 3 attempts, 50ms→1s exponential,
# full-half jitter on, retryable predicate matches default_retryable.
# ---------------------------------------------------------------------------


@dataclass
class RetryPolicy:
    """Backoff + retry policy. Defaults: 3 attempts,
    50ms initial → 1s cap, doubling per attempt, jitter on.
    """

    max_attempts: int = 3
    initial_backoff_ms: int = 50
    max_backoff_ms: int = 1000
    backoff_multiplier: float = 2.0
    jitter: bool = True
    retryable: Callable[[BaseException], bool] = field(default=default_retryable)

    def __post_init__(self) -> None:
        # Clamp to sane defaults.
        self.max_attempts = max(1, int(self.max_attempts))
        self.initial_backoff_ms = max(0, int(self.initial_backoff_ms))
        self.max_backoff_ms = max(self.initial_backoff_ms, int(self.max_backoff_ms))
        self.backoff_multiplier = max(1.0, float(self.backoff_multiplier))

    def compute_backoff_ms(self, attempt: int) -> float:
        """Backoff for ``attempt`` (1-indexed). True ceiling at
        ``max_backoff_ms`` AFTER jitter."""
        exp = max(0, attempt - 1)
        scaled = self.initial_backoff_ms * (self.backoff_multiplier**exp)
        pre_cap = min(self.max_backoff_ms, scaled)
        if self.jitter:
            pre_cap = pre_cap * (0.5 + 0.5 * random.random())
        return min(self.max_backoff_ms, max(0.0, pre_cap))


def run_retry(policy: RetryPolicy, op: Callable[[], Any]) -> Any:
    """Run ``op`` under ``policy``. On retryable failure, sleep
    the computed backoff and re-issue. On exhaustion or non-
    retryable, re-raise the last exception.
    """
    last_exc: Optional[BaseException] = None
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return op()
        except BaseException as e:
            last_exc = e
            if attempt == policy.max_attempts or not policy.retryable(e):
                raise
            ms = policy.compute_backoff_ms(attempt)
            if ms > 0:
                time.sleep(ms / 1000.0)
    # Defensive — loop returns or raises in every iteration.
    assert last_exc is not None
    raise last_exc  # pragma: no cover


# ---------------------------------------------------------------------------
# HedgePolicy + run_hedge.
#
# Uses threads (one per target) because the underlying raw call
# is synchronous from Python's perspective. First successful
# completion wins; if all fail, surface the PRIMARY's error
# (index 0) deterministically.
# ---------------------------------------------------------------------------


@dataclass
class HedgePolicy:
    """Hedge policy: primary at t=0, hedges at delay_ms * idx.
    Defaults: 50ms delay, 1 hedge.
    """

    delay_ms: int = 50
    hedges: int = 1

    def __post_init__(self) -> None:
        self.delay_ms = max(0, int(self.delay_ms))
        self.hedges = max(0, int(self.hedges))


def run_hedge(
    policy: HedgePolicy,
    targets: Sequence[int],
    op: Callable[[int], Any],
) -> Any:
    """Race ``op(target)`` across the listed targets. First
    successful return wins; if every call fails, raises the
    primary's exception (lowest target index with a recorded
    error) for deterministic diagnostics.
    """
    return _race_hedge(policy, targets, lambda target, _cancel: op(target))


def _race_hedge(
    policy: HedgePolicy,
    targets: Sequence[int],
    op: Callable[[int, Any], Any],
) -> Any:
    """:func:`run_hedge`, handing each call a :class:`Cancellable` that is
    cancelled if the call is still out once the race is over (``None`` for
    a call that has nothing to race).
    """
    if not targets:
        # Match the Rust SDK + Node binding's NoRoute on empty.
        raise RpcNoRouteError("hedge: empty targets list")
    if policy.hedges == 0 or len(targets) == 1:
        return op(targets[0], None)

    fanout = min(len(targets), 1 + policy.hedges)
    selected = list(targets[:fanout])
    cancels = [Cancellable() for _ in selected]
    finished = [False] * fanout
    results: list[tuple[bool, Any]] = [(False, None)] * fanout
    done_event = threading.Event()
    # Set with the first success, or when the last target has failed.
    settled = threading.Event()
    running = fanout
    lock = threading.Lock()

    def worker(idx: int, target: int) -> None:
        nonlocal running
        if idx > 0:
            # Stagger the hedge fires.
            if done_event.wait(timeout=(policy.delay_ms * idx) / 1000.0):
                return  # Winner already resolved before our hedge fires.
        try:
            value = op(target, cancels[idx])
            with lock:
                finished[idx] = True
                if not done_event.is_set():
                    results[idx] = (True, value)
                    done_event.set()
                    settled.set()
        except BaseException as e:
            with lock:
                finished[idx] = True
                results[idx] = (False, e)
                running -= 1
                if running == 0:
                    settled.set()

    threads = [
        threading.Thread(target=worker, args=(i, t), daemon=True)
        for i, t in enumerate(selected)
    ]
    for t in threads:
        t.start()

    # Not for every thread: a slow target would hold back the answer that
    # hedging got from a fast one.
    try:
        settled.wait()
    finally:
        # Also when the wait was interrupted: nobody wants the calls now.
        done_event.set()
        with lock:
            outcome = list(results)
            lost = [c for c, over in zip(cancels, finished) if not over]
        for cancel in lost:
            cancel.cancel()

    # First successful result wins (we set done_event under lock).
    for ok, value in outcome:
        if ok:
            return value
    # All failed — surface the primary's error deterministically.
    for ok, value in outcome:
        if not ok and isinstance(value, BaseException):
            raise value
    # Defensive — `targets` was non-empty so at least one slot
    # must hold an exception by here.
    raise RpcError("hedge: drained with no error captured (bug)")  # pragma: no cover


# ---------------------------------------------------------------------------
# CircuitBreaker — mirrors net_sdk::mesh_rpc_resilience::CircuitBreaker.
#
# Three-state machine (closed → open → half-open → closed/open).
# Long-lived; instantiate once per logical downstream and share
# (it's thread-safe via an internal lock).
# ---------------------------------------------------------------------------


class BreakerOpenError(Exception):
    """Raised by :meth:`CircuitBreaker.call` when state is Open.

    Message carries the canonical ``nrpc:breaker_open:`` prefix so
    ``classify_error`` can dispatch on it the same way it does for
    binding-side errors.
    """

    def __init__(self) -> None:
        super().__init__("nrpc:breaker_open: circuit breaker is open")


_STATE_CLOSED = "closed"
_STATE_OPEN = "open"
_STATE_HALF_OPEN = "half-open"


class CircuitBreaker:
    """Three-state circuit breaker. Long-lived; instantiate once
    per logical downstream and share across calls (thread-safe).
    """

    def __init__(
        self,
        failure_threshold: int = 5,
        reset_after_ms: int = 30_000,
        success_threshold: int = 1,
        failure_predicate: Callable[[BaseException], bool] = default_breaker_failure,
    ) -> None:
        self.failure_threshold = max(1, int(failure_threshold))
        self.reset_after_ms = max(0, int(reset_after_ms))
        self.success_threshold = max(1, int(success_threshold))
        self.failure_predicate = failure_predicate
        self._lock = threading.Lock()
        self._state = _STATE_CLOSED
        self._consecutive_failures = 0
        self._consecutive_successes = 0
        self._opened_at: float = 0.0
        self._probe_in_flight = False

    def state(self) -> str:
        with self._lock:
            return self._state

    def consecutive_failures(self) -> int:
        with self._lock:
            return self._consecutive_failures

    def reset(self) -> None:
        """Operator override — force the breaker back to Closed
        and zero all counters."""
        with self._lock:
            self._state = _STATE_CLOSED
            self._consecutive_failures = 0
            self._consecutive_successes = 0
            self._opened_at = 0.0
            self._probe_in_flight = False

    def call(self, op: Callable[[], Any]) -> Any:
        """Wrap ``op``. Returns the result on success; raises
        :class:`BreakerOpenError` when state is Open within the
        cooldown window; re-raises ``op``'s exception on failure
        (after recording per the failure predicate).
        """
        admission = self._try_admit()
        if admission == "reject":
            raise BreakerOpenError()
        try:
            value = op()
        except BaseException as e:
            self._record_outcome(admission, ok=False, err=e)
            raise
        else:
            self._record_outcome(admission, ok=True, err=None)
            return value

    def _try_admit(self) -> str:
        with self._lock:
            if self._state == _STATE_CLOSED:
                return "closed"
            if self._state == _STATE_OPEN:
                elapsed_ms = (time.monotonic() - self._opened_at) * 1000.0
                if elapsed_ms >= self.reset_after_ms:
                    self._state = _STATE_HALF_OPEN
                    self._consecutive_successes = 0
                    self._probe_in_flight = True
                    return "half-open-probe"
                return "reject"
            # half-open
            if self._probe_in_flight:
                return "reject"
            self._probe_in_flight = True
            return "half-open-probe"

    def _record_outcome(
        self,
        admission: str,
        *,
        ok: bool,
        err: Optional[BaseException],
    ) -> None:
        with self._lock:
            if admission == "closed":
                if ok:
                    self._consecutive_failures = 0
                elif err is not None and self.failure_predicate(err):
                    self._consecutive_failures += 1
                    if self._consecutive_failures >= self.failure_threshold:
                        self._state = _STATE_OPEN
                        self._opened_at = time.monotonic()
                        self._consecutive_successes = 0
                # Predicate said "not a failure" → leave counters.
                return
            # half-open-probe
            self._probe_in_flight = False
            if ok:
                self._consecutive_successes += 1
                if self._consecutive_successes >= self.success_threshold:
                    self._state = _STATE_CLOSED
                    self._consecutive_failures = 0
                    self._consecutive_successes = 0
                    self._opened_at = 0.0
            elif err is not None and self.failure_predicate(err):
                # Failed probe → re-open with fresh cooldown.
                self._state = _STATE_OPEN
                self._opened_at = time.monotonic()
                self._consecutive_failures = 0
                self._consecutive_successes = 0


__all__ = [
    # Resilience classes + helpers
    "BreakerOpenError",
    "CircuitBreaker",
    "HedgePolicy",
    "RetryPolicy",
    "TypedMeshRpc",
    "schema_violation",
    "TypedRpcStream",
    "classify_error",
    "default_breaker_failure",
    "default_retryable",
    "run_hedge",
    "run_retry",
    # Status code constants
    "NRPC_TYPED_BAD_REQUEST",
    "NRPC_TYPED_HANDLER_ERROR",
    # Error classes — re-exported so users who need both the
    # wrapper AND the typed exceptions can `from net.mesh_rpc
    # import RpcCodecError` from one place. These are the SAME
    # objects exposed under `net.RpcError` etc.
    "Cancellable",
    "RpcAppError",
    "RpcCancelledError",
    "RpcCapabilityDeniedError",
    "RpcCodecError",
    "RpcError",
    "RpcNoRouteError",
    "RpcServerError",
    "RpcTimeoutError",
    "RpcTransportError",
    "ServeHandle",
]
