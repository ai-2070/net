"""Tests for the declarative view (``ViewAdapter``) through the pyo3
boundary.

The reducers are covered by the Rust unit tests in
``src/adapter/net/cortex/view/``. This file holds what the binding
adds: Python objects in and out, key shapes, the watch iterator,
snapshot round-trip, and error mapping.
"""

import json
import threading

import pytest

from net._net import CortexError, Redex, ViewAdapter

ORIGIN = 0xABCDEF01

ORDERS = {
    "key": ["/tenant", "/order"],
    "fields": {
        "status": {"op": "last", "path": "/status"},
        "events": {"op": "count"},
        "total": {"op": "sum", "path": "/amount"},
        "history": {"op": "append", "path": "/status", "cap": 2},
    },
    "delete_when": {"path": "/status", "equals": "deleted"},
}

_channels = iter(range(1, 10_000))


def channel() -> str:
    return f"test/view-{next(_channels)}"


def settle(view: ViewAdapter, seq: int) -> None:
    view.wait_for_token(view.token(seq), deadline_ms=5000)


def test_folds_json_events_into_rows() -> None:
    view = ViewAdapter.open(Redex(), channel(), ORIGIN, ORDERS)
    view.ingest({"tenant": "a", "order": 1, "status": "placed", "amount": 40})
    view.ingest({"tenant": "a", "order": 2, "status": "placed", "amount": 5})
    view.ingest({"tenant": "b", "order": 1, "status": "placed", "amount": 7})
    seq = view.ingest({"tenant": "a", "order": 1, "status": "paid", "amount": 2})
    settle(view, seq)

    assert view.count() == 3
    # The integer key component 1 is the row key "1".
    assert view.get(["a", "1"]) == {
        "status": "paid",
        "events": 2,
        "total": 42,
        "history": ["placed", "paid"],
    }
    assert view.get(("a", "9")) is None

    assert [k for k, _ in view.list(prefix="a")] == [["a", "1"], ["a", "2"]]
    first = view.list(limit=1)
    assert len(first) == 1
    rest = view.list(after=first[0][0])
    assert ["/".join(k) for k, _ in rest] == ["a/2", "b/1"]
    view.close()


def test_big_integers_survive_the_boundary() -> None:
    """Rows come back through ``json.loads``, so an i64 total is an
    exact Python int (a float-based path would round it)."""
    view = ViewAdapter.open(
        Redex(),
        channel(),
        ORIGIN,
        {"fields": {"total": {"op": "sum", "path": "/n"}}},
    )
    view.ingest({"n": 9007199254740993})
    settle(view, view.ingest({"n": 2}))
    assert view.get() == {"total": 9007199254740995}
    view.close()


def test_skips_and_counts_bad_events() -> None:
    view = ViewAdapter.open(Redex(), channel(), ORIGIN, ORDERS)
    view.ingest({"tenant": "a", "order": 1, "status": "placed", "amount": 1})
    view.ingest({"order": 1, "amount": 1})  # no tenant: key error
    seq = view.ingest({"tenant": "a", "order": 1, "status": "paid", "amount": "lots"})
    settle(view, seq)

    # The bad amount skipped only `total`; the same event still updated
    # the other fields.
    row = view.get(["a", "1"])
    assert (row["status"], row["events"], row["total"]) == ("paid", 2, 1)
    stats = view.stats()
    assert stats == {
        "applied": 2,
        "payload_errors": 0,
        "key_errors": 1,
        "type_errors": 1,
        "overflow_errors": 0,
        "cap_drops": 0,
        "last_error_seq": seq,
    }
    assert view.is_running()
    view.close()


def test_key_shapes() -> None:
    redex = Redex()
    by_id = ViewAdapter.open(
        redex, channel(), ORIGIN, {"key": "/id", "fields": {"n": {"op": "count"}}}
    )
    settle(by_id, by_id.ingest({"id": "x"}))
    assert by_id.get("x") == {"n": 1}
    with pytest.raises(ValueError):
        by_id.get(7)
    by_id.close()

    single = ViewAdapter.open(
        redex,
        channel(),
        ORIGIN,
        {"fields": {"n": {"op": "count"}, "last": {"op": "last", "path": ""}}},
    )
    settle(single, single.ingest_json('[1, "two", null]'))
    assert single.get() == {"n": 1, "last": [1, "two", None]}
    single.close()


def test_config_is_a_dict_or_json_text_and_is_validated() -> None:
    cfg = {"fields": {"n": {"op": "count"}}}
    for config in (cfg, json.dumps(cfg)):
        view = ViewAdapter.open(Redex(), channel(), ORIGIN, config)
        assert json.loads(view.config_json()) == {
            "envelope": "cortex",
            "on_error": "skip",
            "fields": {"n": {"op": "count"}},
        }
        # The canonical form is itself a valid config.
        again = ViewAdapter.open(Redex(), channel(), ORIGIN, view.config_json())
        assert again.config_json() == view.config_json()
        again.close()
        view.close()

    def open_(config: object) -> ViewAdapter:
        return ViewAdapter.open(Redex(), channel(), ORIGIN, config)

    with pytest.raises(CortexError, match="unknown op"):
        open_({"fields": {"n": {"op": "average", "path": "/x"}}})
    with pytest.raises(CortexError, match="unknown key"):
        open_({"fields": {"n": {"op": "count"}}, "extra": 1})
    # The terse form from an earlier draft of the design is not accepted.
    with pytest.raises(CortexError, match='"op"'):
        open_({"fields": {"status": {"last": "/status"}}})
    with pytest.raises(CortexError, match="not valid JSON"):
        open_("{not json")


def test_ingest_refuses_what_is_not_json() -> None:
    view = ViewAdapter.open(
        Redex(), channel(), ORIGIN, {"fields": {"n": {"op": "count"}}}
    )
    with pytest.raises(TypeError):
        view.ingest({1, 2, 3})  # a set is not JSON-serializable
    with pytest.raises(CortexError):
        view.ingest_json("{not json")
    view.close()


def test_watch_yields_current_row_changes_and_a_delete_as_none() -> None:
    view = ViewAdapter.open(Redex(), channel(), ORIGIN, ORDERS)
    rows = view.watch(["a", "1"])

    assert next(rows) is None  # absent to begin with

    settle(view, view.ingest({"tenant": "a", "order": 1, "status": "placed", "amount": 4}))
    row = next(rows)
    assert (row["status"], row["total"]) == ("placed", 4)

    settle(view, view.ingest({"tenant": "a", "order": 1, "status": "deleted"}))
    assert next(rows) is None  # the delete, not the end of iteration

    rows.close()
    with pytest.raises(StopIteration):
        next(rows)
    view.close()


def next_within(it, seconds: float = 5.0):
    """``next(it)`` on a worker thread, so a watch that never ends fails
    the test instead of hanging the run. Returns the value, or the
    ``StopIteration`` instance when the iterator ended."""
    box: list = []

    def run() -> None:
        try:
            box.append(next(it))
        except StopIteration as stop:
            box.append(stop)

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(seconds)
    assert not worker.is_alive(), f"next() did not return within {seconds}s"
    return box[0]


def test_watch_ends_when_the_view_closes() -> None:
    view = ViewAdapter.open(Redex(), channel(), ORIGIN, ORDERS)
    rows = view.watch(["a", "1"])
    assert next_within(rows) is None
    view.close()
    # The fold stopped, so the iterator ends instead of blocking forever.
    assert isinstance(next_within(rows), StopIteration)

    view2 = ViewAdapter.open(Redex(), channel(), ORIGIN, ORDERS)
    idle = view2.watch(["a", "1"])
    assert next_within(idle) is None
    idle.close()
    assert isinstance(next_within(idle), StopIteration)
    view2.close()


def test_snapshot_restore_resumes_without_double_counting() -> None:
    redex = Redex()
    name = channel()
    view = ViewAdapter.open(redex, name, ORIGIN, ORDERS)
    view.ingest({"tenant": "a", "order": 1, "status": "placed", "amount": 10})
    view.ingest({"tenant": "a", "order": 1, "amount": "bad"})  # skipped field, early
    seq = view.ingest({"tenant": "a", "order": 1, "status": "paid", "amount": 5})
    settle(view, seq)
    state_bytes, last_seq = view.snapshot()
    assert last_seq == seq

    # One more event after the snapshot, for the restore to replay.
    settle(view, view.ingest({"tenant": "a", "order": 1, "status": "shipped", "amount": 1}))
    view.close()

    restored = ViewAdapter.open_from_snapshot(
        redex, name, ORIGIN, ORDERS, state_bytes, last_seq
    )
    row = restored.get(["a", "1"])
    assert (row["status"], row["events"], row["total"]) == ("shipped", 4, 16)
    assert restored.stats()["type_errors"] == 1
    restored.close()

    other = {"key": ["/tenant", "/order"], "fields": {"events": {"op": "count"}}}
    with pytest.raises(CortexError, match="different view config"):
        ViewAdapter.open_from_snapshot(redex, name, ORIGIN, other, state_bytes, last_seq)


def test_a_raw_view_folds_a_log_written_with_a_plain_append() -> None:
    redex = Redex()
    name = channel()
    file = redex.open_file(name)
    file.append(json.dumps({"id": "a", "n": 2}).encode())
    file.append(json.dumps({"id": "a", "n": 3}).encode())

    view = ViewAdapter.open(
        redex,
        name,
        ORIGIN,
        {
            "envelope": "raw",
            "key": "/id",
            "fields": {"total": {"op": "sum", "path": "/n"}},
        },
    )
    # No wait: open returns caught up.
    assert view.get("a") == {"total": 5}
    view.close()


def test_stop_halts_the_view_and_waiters_raise() -> None:
    view = ViewAdapter.open(
        Redex(),
        channel(),
        ORIGIN,
        {
            "on_error": "stop",
            "key": "/id",
            "fields": {"total": {"op": "sum", "path": "/x"}},
        },
    )
    settle(view, view.ingest({"id": "a", "x": 1}))
    view.ingest({"id": "a", "x": "oops"})
    after = view.ingest({"id": "a", "x": 1})
    with pytest.raises(CortexError):
        view.wait_for_seq(after)
    assert not view.is_running()
    assert view.get("a") == {"total": 1}
