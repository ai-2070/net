"""Smoke tests for the raw `RedexFile` surface.

Exercises append / append_batch / read_range / tail / close and the
sync `RedexTailIter` lifecycle. Mirrors the vitest and Rust SDK
redex suites.
"""

import asyncio
import inspect
import threading
import time

import pytest

import net

from net import Redex, RedexError, RedexEvent, RedexFile


def test_open_file_returns_handle() -> None:
    redex = Redex()
    file = redex.open_file("test/basic")
    assert isinstance(file, RedexFile)
    assert len(file) == 0


def test_append_and_read_range() -> None:
    redex = Redex()
    file = redex.open_file("test/rr")
    seq = file.append(b"hello")
    assert seq == 0
    assert len(file) == 1

    events = file.read_range(0, 10)
    assert len(events) == 1
    ev = events[0]
    assert isinstance(ev, RedexEvent)
    assert ev.seq == 0
    assert bytes(ev.payload) == b"hello"
    assert ev.is_inline is False  # 5 bytes > 8-byte inline threshold? Actually fits but not marked inline in append path


def test_append_batch_returns_first_seq() -> None:
    redex = Redex()
    file = redex.open_file("test/batch")
    first = file.append_batch([b"a", b"b", b"c"])
    assert first == 0
    assert len(file) == 3
    events = file.read_range(0, 5)
    assert [bytes(e.payload) for e in events] == [b"a", b"b", b"c"]


def test_append_batch_empty_returns_none() -> None:
    """Pin the breaking-change semantics from the Rust core:
    `append_batch([])` returns `None` rather than `0`. Pre-fix the
    Rust side returned `0` (the first seq that *would have been*
    assigned), which collided with the legitimate "first event of a
    non-empty batch is seq 0" return — callers couldn't distinguish
    "I appended nothing" from "I appended one event at seq 0". The
    Node binding pins this with its own
    `'append_batch returns null on empty input'` test in
    `bindings/node/test/redex.test.ts`; this is the Python parity.
    """
    redex = Redex()
    file = redex.open_file("test/batch-empty")
    first = file.append_batch([])
    assert first is None
    assert len(file) == 0


def test_repeat_open_returns_same_handle() -> None:
    redex = Redex()
    a = redex.open_file("test/shared")
    a.append(b"from-a")
    b = redex.open_file("test/shared")
    assert len(b) == 1


def test_invalid_channel_name_raises_redex_error() -> None:
    redex = Redex()
    with pytest.raises(RedexError):
        redex.open_file("bad name with spaces")


def test_mutually_exclusive_fsync_raises() -> None:
    redex = Redex()
    with pytest.raises(RedexError):
        redex.open_file("test/bad-fsync", fsync_every_n=10, fsync_interval_ms=100)


def test_fsync_every_n_zero_rejected() -> None:
    redex = Redex()
    with pytest.raises(RedexError):
        redex.open_file("test/zero", fsync_every_n=0)


def test_tail_backfill_and_live() -> None:
    redex = Redex()
    file = redex.open_file("test/tail")
    file.append(b"early-1")
    file.append(b"early-2")

    it = file.tail(from_seq=0)

    first = next(it)
    assert bytes(first.payload) == b"early-1"

    second = next(it)
    assert bytes(second.payload) == b"early-2"

    # Spawn a thread that appends live while the main thread waits on
    # the iterator.
    def later() -> None:
        time.sleep(0.02)
        file.append(b"live")

    t = threading.Thread(target=later, daemon=True)
    t.start()
    third = next(it)
    t.join()
    assert bytes(third.payload) == b"live"
    assert third.seq == 2

    it.close()
    with pytest.raises(StopIteration):
        next(it)


def test_tail_from_seq_skips_earlier() -> None:
    redex = Redex()
    file = redex.open_file("test/from-seq")
    for i in range(5):
        file.append(f"e{i}".encode())
    it = file.tail(from_seq=3)
    first = next(it)
    assert first.seq == 3
    it.close()


def test_close_on_file_ends_tail_iter() -> None:
    redex = Redex()
    file = redex.open_file("test/close-file")
    file.append(b"x")
    it = file.tail(from_seq=0)
    _ = next(it)   # drain backfill

    # Close the file in a background thread; the iterator's next()
    # should return promptly rather than hang.
    def close_soon() -> None:
        time.sleep(0.02)
        file.close()

    t = threading.Thread(target=close_soon, daemon=True)
    t.start()

    # Wait for StopIteration with a soft budget (the thread will pump
    # close within ~20ms, iter.next() should then return immediately).
    start = time.monotonic()
    with pytest.raises(StopIteration):
        next(it)
    elapsed = time.monotonic() - start
    t.join()
    assert elapsed < 2.0, f"tail iter hung for {elapsed:.2f}s after file.close()"


def test_retention_options_accepted() -> None:
    redex = Redex()
    # Non-error smoke — ensure retention kwargs plumb through without
    # blowing up on type coercion.
    file = redex.open_file(
        "test/retention",
        retention_max_events=100,
        retention_max_bytes=1024 * 1024,
        retention_max_age_ms=60_000,
    )
    assert len(file) == 0


def _capped(redex: Redex, name: str) -> RedexFile:
    file = redex.open_file(name, retention_max_events=2)
    for i in range(5):
        file.append(f"e{i}".encode())
    return file


def _retained(file: RedexFile) -> list[int]:
    return [e.seq for e in file.read_range(0, 1000)]


def test_sweep_retention_enforces_a_cap_that_append_leaves_alone() -> None:
    # Retention is not applied on append. Until sweep_retention existed, a
    # cap set here was never enforced on an unreplicated channel: the
    # binding accepted the kwarg and nothing ever acted on it.
    redex = Redex()
    a = _capped(redex, "test/sweep/a")
    b = _capped(redex, "test/sweep/b")
    assert len(_retained(a)) == 5

    a.sweep_retention()
    assert _retained(a) == [3, 4]
    assert len(_retained(b)) == 5

    # The manager sweeps every open file.
    redex.sweep_retention()
    assert _retained(b) == [3, 4]


def test_retention_slack_reaches_the_config(tmp_path) -> None:
    redex = Redex(persistent_dir=str(tmp_path))
    for slack, left in [(True, 9), (False, 8)]:
        file = redex.open_file(
            f"test/slack/{left}",
            persistent=True,
            retention_max_events=8,
            retention_slack=slack,
        )
        for _ in range(9):
            file.append(b"event")
        file.sweep_retention()
        assert len(file) == left
        file.close()


def test_sweep_retention_leaves_an_uncapped_file_untouched() -> None:
    file = Redex().open_file("test/sweep/uncapped")
    for _ in range(5):
        file.append(b"x")
    file.sweep_retention()
    assert len(_retained(file)) == 5


def test_len_is_the_retained_count_not_the_next_seq() -> None:
    # `len(f)` counts retained events. After a sweep it falls below the
    # next sequence, so `read_range(0, len(f))` misses the newest events;
    # the appended seq (`read_range` is half-open, so `seq + 1`) is the
    # bound that reads through the latest append.
    file = Redex().open_file("test/len-vs-seq", retention_max_events=2)
    for i in range(4):
        file.append(f"e{i}".encode())
    file.sweep_retention()
    seq = file.append(b"e4")
    assert seq == 4
    assert len(file) == 3
    assert [e.seq for e in file.read_range(0, len(file))] == [2]
    assert [e.seq for e in file.read_range(0, seq + 1)] == [2, 3, 4]


def test_async_sweep_retention_is_awaitable_and_enforces_the_cap(tmp_path) -> None:
    # The async sibling must not run the sweep on the event-loop thread:
    # compacting a persistent file is disk I/O. It returns an awaitable
    # (the sweep runs on a worker thread), so calling it without `await`
    # sweeps nothing. A persistent file exercises the compaction path.
    from net import AsyncRedexFile

    redex = Redex(persistent_dir=str(tmp_path))
    file = redex.open_file("test/sweep/async", persistent=True, retention_max_events=2)
    for i in range(5):
        file.append(f"e{i}".encode())
    af = AsyncRedexFile(file)

    async def _run() -> None:
        pending = af.sweep_retention()
        assert inspect.isawaitable(pending)
        assert await pending is None

    asyncio.run(_run())
    assert _retained(file) == [3, 4]
    file.close()


def test_replicated_open_file_runs_on_the_mesh_runtime():
    """A replicated ``open_file`` spawns its replication runtime.

    That spawn ran on the Python thread, which has no tokio reactor, so
    the first replicated ``open_file`` raised ``PanicException: there is
    no reactor running``. ``enable_replication`` now records the mesh's
    runtime and ``open_file`` enters it.
    """
    # `net` always imports and `enable_replication` exists either way (a
    # stub raises without the feature); `NetMesh` is what goes missing.
    if not hasattr(net, "NetMesh"):
        pytest.fail("wheel built without the `net` feature")
    mesh = net.NetMesh("127.0.0.1:0", "7a" * 32)
    try:
        r = Redex()
        r.enable_replication(mesh)
        file = r.open_file(
            "py/repl",
            replication=True,
            replication_heartbeat_ms=150,
            replication_placement="pinned",
            replication_pinned_nodes=[mesh.node_id],
        )
        assert r.replication_runtime_count() == 1
        assert 'channel="py/repl"' in r.replication_prometheus_text()
        assert file.append(b"x") == 0
    finally:
        mesh.shutdown()


def _wait_for(what, predicate, timeout=8.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            pytest.fail(f"timed out: {what}")
        time.sleep(0.05)


def test_replicated_channel_reaches_the_other_node(mesh_pair):
    """A pinned pair bootstraps, elects the pinned leader and replicates.

    Before the runtime bootstrapped pinned members, a replicated channel
    never left ``Idle`` unless a test drove the coordinator by hand, so
    nothing crossed nodes through this API.
    """
    a, b = mesh_pair
    ra, rb = Redex(), Redex()
    try:
        ra.enable_replication(a)
        rb.enable_replication(b)
        kwargs = dict(
            replication=True,
            replication_heartbeat_ms=150,
            replication_placement="pinned",
            replication_pinned_nodes=[a.node_id, b.node_id],
            replication_leader_pinned=a.node_id,
        )
        fa = ra.open_file("py/repl-pair", **kwargs)
        fb = rb.open_file("py/repl-pair", **kwargs)
        _wait_for(
            "A elected leader",
            lambda: 'dataforts_leader_changes_total{channel="py/repl-pair"} 1'
            in ra.replication_prometheus_text(),
        )
        for i in range(8):
            fa.append(f"event-{i}".encode())
        _wait_for("B caught up", lambda: len(fb.read_range(0, 8)) == 8)
        assert bytes(fb.read_range(7, 8)[0].payload) == b"event-7"
    finally:
        ra.disable_replication()
        rb.disable_replication()


def test_disable_replication_stops_every_channel_runtime():
    mesh = net.NetMesh("127.0.0.1:0", "7a" * 32)
    r = Redex()
    try:
        r.enable_replication(mesh)
        f = r.open_file(
            "py/repl-off",
            replication=True,
            replication_placement="pinned",
            replication_pinned_nodes=[mesh.node_id],
        )
        assert r.replication_runtime_count() == 1
        r.disable_replication()
        r.disable_replication()  # idempotent
        assert r.replication_runtime_count() == 0
        assert r.replication_prometheus_text() == ""
        assert f.append(b"still a local log") == 0
    finally:
        r.disable_replication()
        mesh.shutdown()


def test_peer_sync_rate_reaches_the_channel_config():
    """As below, and a rate under one sync window is refused."""
    mesh = net.NetMesh("127.0.0.1:0", "7b" * 32)
    r = Redex()
    try:
        r.enable_replication(mesh)
        kwargs = dict(
            replication=True,
            replication_placement="pinned",
            replication_pinned_nodes=[mesh.node_id],
        )
        rate = "replication_peer_sync_bytes_per_s"
        with pytest.raises(net.RedexError, match="peer_sync_bytes_per_s 0 below"):
            r.open_file("py/rate", **{rate: 0}, **kwargs)
        r.open_file("py/rate", **{rate: 262_144}, **kwargs)
        with pytest.raises(net.RedexError, match="different"):
            r.open_file("py/rate", **kwargs)
        with pytest.raises(net.RedexError, match=rate):
            r.open_file("py/rate-stray", **{rate: 262_144})
    finally:
        r.disable_replication()
        mesh.shutdown()


def test_on_behind_retention_reaches_the_channel_config():
    mesh = net.NetMesh("127.0.0.1:0", "7c" * 32)
    r = Redex()
    try:
        r.enable_replication(mesh)
        kwargs = dict(
            replication=True,
            replication_placement="pinned",
            replication_pinned_nodes=[mesh.node_id],
        )
        policy = "replication_on_behind_retention"
        with pytest.raises(net.RedexError, match="expected 'hold' or 'reset'"):
            r.open_file("py/behind", **{policy: "discard"}, **kwargs)
        r.open_file("py/behind", **{policy: "reset"}, **kwargs)
        with pytest.raises(net.RedexError, match="different"):
            r.open_file("py/behind", **{policy: "hold"}, **kwargs)
        r.open_file("py/behind-default", **kwargs)
        r.open_file("py/behind-default", **{policy: "hold"}, **kwargs)
        with pytest.raises(net.RedexError, match=policy):
            r.open_file("py/behind-stray", **{policy: "reset"})
    finally:
        r.disable_replication()
        mesh.shutdown()


def test_quiet_when_idle_reaches_the_channel_config():
    """A reopen must bring the config the channel was opened with, so a
    dropped switch would make the two configs the same."""
    mesh = net.NetMesh("127.0.0.1:0", "7a" * 32)
    r = Redex()
    try:
        r.enable_replication(mesh)
        kwargs = dict(
            replication=True,
            replication_placement="pinned",
            replication_pinned_nodes=[mesh.node_id],
        )
        r.open_file("py/quiet", replication_quiet_when_idle=True, **kwargs)
        r.open_file("py/quiet", replication_quiet_when_idle=True, **kwargs)
        with pytest.raises(net.RedexError, match="different"):
            r.open_file("py/quiet", **kwargs)
        with pytest.raises(net.RedexError, match="replication_quiet_when_idle"):
            r.open_file("py/quiet-stray", replication_quiet_when_idle=True)
    finally:
        r.disable_replication()
        mesh.shutdown()


def test_interval_fsync_open_file_without_a_mesh(tmp_path):
    """``open_file`` spawns the interval fsync timer; with no mesh adopted
    that ran on the Python thread and raised ``PanicException: there is
    no reactor running``. It now runs on the shared binding runtime."""
    r = Redex(persistent_dir=str(tmp_path))
    f = r.open_file("py/fsync", persistent=True, fsync_interval_ms=50)
    assert f.append(b"durable") == 0
    f.close()


def test_standard_placement_replicates_without_a_node_list(mesh_pair):
    """``replication_placement="standard"`` (the default) used to start
    with an empty replica set and never replicate. Each node now
    advertises candidacy, both pick the same two replicas, and the
    pinned leader's writes reach the other."""
    a, b = mesh_pair
    ra, rb = Redex(), Redex()
    try:
        ra.enable_replication(a)
        rb.enable_replication(b)
        kwargs = dict(
            replication=True,
            replication_factor=2,
            replication_heartbeat_ms=150,
            replication_leader_pinned=a.node_id,
        )
        fa = ra.open_file("py/repl-standard", **kwargs)
        fb = rb.open_file("py/repl-standard", **kwargs)
        _wait_for(
            "A elected leader",
            lambda: 'dataforts_leader_changes_total{channel="py/repl-standard"} 1'
            in ra.replication_prometheus_text(),
            timeout=30.0,
        )
        for i in range(4):
            fa.append(f"event-{i}".encode())
        _wait_for("B caught up", lambda: len(fb.read_range(0, 4)) == 4)
    finally:
        ra.disable_replication()
        rb.disable_replication()


def test_colocation_strict_without_a_chain_is_rejected():
    mesh = net.NetMesh("127.0.0.1:0", "7a" * 32)
    try:
        r = Redex()
        r.enable_replication(mesh)
        with pytest.raises(net.RedexError, match="colocate-with-strict"):
            r.open_file(
                "py/colo",
                replication=True,
                replication_placement="colocation_strict",
            )
        f = r.open_file(
            "py/colo-ok",
            replication=True,
            replication_placement="colocation_strict",
            replication_placement_metadata={"colocate-with-strict": "00000000000000ab"},
        )
        assert f.append(b"x") == 0
    finally:
        mesh.shutdown()


def test_other_threads_run_while_a_persistent_file_opens(tmp_path) -> None:
    """Failure-mode audit issue 151: opening reads and checks the whole file,
    and held the GIL for all of it."""
    writer = Redex(persistent_dir=str(tmp_path))
    file = writer.open_file("test/open/gil", persistent=True)
    for _ in range(64):
        file.append_batch([b"x" * 1024] * 1024)
    file.close()

    def longest_pause_while_opening() -> float:
        """The other thread's longest pause, as a share of the open."""
        redex = Redex(persistent_dir=str(tmp_path))
        longest = 0.0
        ready = threading.Event()
        done = threading.Event()

        def spin() -> None:
            nonlocal longest
            last = time.perf_counter()
            ready.set()
            while not done.is_set():
                now = time.perf_counter()
                longest = max(longest, now - last)
                last = now
            longest = max(longest, time.perf_counter() - last)

        other = threading.Thread(target=spin)
        other.start()
        ready.wait()
        started = time.perf_counter()
        opened = redex.open_file("test/open/gil", persistent=True)
        took = time.perf_counter() - started
        done.set()
        other.join()
        assert len(opened) == 64 * 1024
        opened.close()
        return longest / took

    # The best of three: another process can hold up a thread at any time.
    assert min(longest_pause_while_opening() for _ in range(3)) < 0.5
