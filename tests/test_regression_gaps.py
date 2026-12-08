"""More guards for the 1.2 fixes: each test here catches a mutation of the engine that tests/test_regressions.py let through.

Every blocking call is bounded, so a regression fails its test instead of hanging the suite.
"""

from __future__ import annotations

import asyncio
import contextvars
import gc
import multiprocessing
import os
import sqlite3
import threading
import time

import pytest

from osiiso import AsyncQueue, Checkpoint, ProcessQueue, SharedQueue, ThreadQueue, as_completed, iter_completed, tmap
from osiiso.processqueue import _Slot

user = contextvars.ContextVar("user", default="nobody")


def within(seconds, fn, *args):
    """Call ``fn(*args)`` on a thread and fail, rather than hang, if it does not return in time."""
    box = {}

    def target():
        try:
            box["value"] = fn(*args)
        except BaseException as exc:
            box["error"] = exc

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(seconds)
    assert not thread.is_alive(), f"{getattr(fn, '__name__', fn)} did not return within {seconds}s"
    if "error" in box:
        raise box["error"]
    return box.get("value")


def new_osiiso_threads(before):
    return sorted(t.name for t in threading.enumerate() if t not in before and t.name.startswith("osiiso"))


def pool_children():
    return [p.name for p in multiprocessing.active_children() if p.name == "osiiso-pool-worker"]


def double(x):
    return x * 2


async def adouble(x):
    return x * 2


async def nap(i):
    await asyncio.sleep(0.01 * i)
    return i


class Unrebuildable(Exception):
    """Pickles by its message alone, which its two-argument __init__ cannot be rebuilt from."""

    def __init__(self, code, detail):
        super().__init__(f"{code}: {detail}")
        self.code = code


# Module-level helpers for ProcessQueue (they must be picklable).
def return_unrebuildable():
    return Unrebuildable(404, "nope")


def pid_of():
    return os.getpid()


def quick(x):
    return x + 1


def failing_initializer():
    raise ValueError("no licence for this worker")


class ExplodingGate:
    """A rate gate whose first reservation fails: an error in the engine's own bookkeeping, outside any task."""

    def __init__(self):
        self.calls = 0

    def reserve(self):
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("gate broke")
        return 0.0


# -- 1. The run window after reset() / clear_results() ------------------------------------------------


class TestRunWindowRestarts:
    def test_thread_reset_starts_the_window_afresh(self):
        q = ThreadQueue(workers=2)
        q.map(double, range(5))
        assert within(10, q.run).total_submitted == 5
        q.reset()
        q.map(double, range(2))
        summary = within(10, q.run)
        assert sorted(summary.values) == [0, 2]
        within(10, q.shutdown)

    async def test_async_clear_results_and_reset_start_the_window_afresh(self):
        q = AsyncQueue(workers=2)
        q.map(adouble, range(5))
        assert (await asyncio.wait_for(q.run(), 10)).total_submitted == 5
        q.clear_results()
        q.map(adouble, range(2))
        assert sorted((await asyncio.wait_for(q.run(), 10)).values) == [0, 2]
        q.reset()
        q.map(adouble, range(3))
        assert sorted((await asyncio.wait_for(q.run(), 10)).values) == [0, 2, 4]
        await asyncio.wait_for(q.shutdown(), 10)

    def test_strict_after_reset_still_sees_failures(self):
        def boom():
            raise ValueError("after reset")

        q = ThreadQueue(workers=1)
        q.map(double, range(3))
        within(10, q.run)
        q.reset()
        q.submit(boom)
        summary = within(10, q.run)
        assert summary.failed == 1
        within(10, q.shutdown)


# -- 2. ProcessQueue replies ---------------------------------------------------------------------------


class TestProcessQueueReplyGaps:
    def test_a_value_the_parent_cannot_rebuild_fails_the_task_and_the_subprocess_survives(self):
        with ProcessQueue(workers=1) as q:
            first = q.submit(pid_of)
            bad = q.submit(return_unrebuildable)
            after = q.submit(pid_of)
            within(60, q.run)
        error = bad.result().exception
        assert isinstance(error, RuntimeError)
        assert "could not be unpickled" in str(error)
        assert first.result().value == after.result().value  # The same subprocess served all three.

    def test_a_subprocess_that_died_in_its_initializer_reports_the_real_error(self):
        q = ProcessQueue(workers=1, initializer=failing_initializer)
        exchange = q._exchange

        def exchange_after_the_subprocess_is_gone(task, ctl, slot):
            slot.proc.join(30)  # Widen the window: the initializer has failed before the task is sent.
            return exchange(task, ctl, slot)

        q._exchange = exchange_after_the_subprocess_is_gone
        handles = q.map(quick, range(2))
        summary = within(90, q.run)
        within(30, q.shutdown)
        assert summary.failed == 2
        for handle in handles:
            error = handle.result().exception
            assert isinstance(error, ValueError), repr(error)
            assert "no licence" in str(error)

    def test_force_shutdown_from_a_hook_leaves_no_thread_or_subprocess_behind(self):
        before = set(threading.enumerate())
        holder = {}

        def on_complete(result):
            holder["q"].shutdown(force=True)

        q = holder["q"] = ProcessQueue(workers=2, on_complete=on_complete)
        q.start()
        q.submit(quick, 0)
        deadline = time.perf_counter() + 60
        left = ["unknown"]
        while time.perf_counter() < deadline and (left or not q.closed or pool_children()):
            time.sleep(0.05)
            left = new_osiiso_threads(before)
        assert q.closed
        assert left == []
        assert pool_children() == []

    def test_each_attempt_is_numbered_while_it_runs_and_retired_when_it_ends(self):
        from osiiso.core import _Task
        from osiiso.sync import _Ctl

        class IdleSlot(_Slot):
            def ensure(self):  # No subprocess: only the bookkeeping around an attempt is under test.
                pass

        q = ProcessQueue(workers=1)
        slot = IdleSlot(None, None, ())
        seen = []
        q._exchange = lambda task, ctl, slot: seen.append(ctl.slot)
        for _ in range(2):
            ctl = _Ctl()
            q._execute(_Task(priority=0, seq=0, fn=quick), ctl, slot)
            assert ctl.slot is None
            slot.terminate(seen[-1][1])  # The interrupt aimed at that attempt arrives after it ended.
            assert not slot.stale
        assert seen[0][1] != seen[1][1]
        q.shutdown()

    def test_process_queue_refuses_a_non_callable(self):
        q = ProcessQueue(workers=1)
        for bad in (None, 42):
            with pytest.raises(TypeError, match="callable"):
                q.submit(bad)
        assert q.pending_count == 0
        q.shutdown()


# -- 3. Workers survive errors outside the task -------------------------------------------------------


class TestWorkerSurvivesEngineErrors:
    def test_thread_worker(self):
        q = ThreadQueue(workers=1)
        q._gate = ExplodingGate()
        bad = q.submit(double, 1)
        good = q.submit(double, 2)
        within(10, q.run)
        assert bad.result().status == "failed"
        assert "gate broke" in bad.result().message
        assert good.result().value == 4
        within(10, q.shutdown)

    async def test_async_worker(self):
        q = AsyncQueue(workers=1)
        q._gate = ExplodingGate()
        bad = q.submit(adouble, 1)
        good = q.submit(adouble, 2)
        await asyncio.wait_for(q.run(), 10)
        assert bad.result().status == "failed"
        assert "gate broke" in bad.result().message
        assert good.result().value == 4
        await asyncio.wait_for(q.shutdown(), 10)

    def test_a_worker_thread_that_cannot_start_is_not_counted(self, monkeypatch):
        start = threading.Thread.start

        def refuse_the_second_worker(thread):
            if thread.name == "osiiso-worker-2":
                raise RuntimeError("can't start new thread")
            start(thread)

        q = ThreadQueue(workers=2)
        q.submit(double, 1)
        with monkeypatch.context() as patch:
            patch.setattr(threading.Thread, "start", refuse_the_second_worker)
            with pytest.raises(RuntimeError, match="can't start new thread"):
                q.start()
        assert q.stats["workers"] == 1
        assert within(10, q.run).values == (2,)
        within(10, q.shutdown)


# -- 4. Completion iteration across threads -----------------------------------------------------------


class TestCompletionAcrossLoops:
    async def test_as_completed_follows_handles_resolved_on_another_loop(self):
        started = threading.Event()
        box = {}

        def serve():
            async def main():
                async with SharedQueue(workers=2, mode="infinite") as q:
                    box["q"] = q
                    started.set()
                    await q.run()

            asyncio.run(main())

        server = threading.Thread(target=serve, daemon=True)
        server.start()
        assert await asyncio.to_thread(started.wait, 10)
        q = box["q"]
        try:
            handles = await asyncio.to_thread(q.map, nap, [3, 1, 2, 0])  # Submitted from a thread that runs no loop.
            async with asyncio.timeout(10):
                order = [handle.value() async for handle in as_completed(handles)]
        finally:
            q.cancel()
            await asyncio.to_thread(server.join, 10)
        assert sorted(order) == [0, 1, 2, 3]
        assert not server.is_alive()


# -- 5. Calls from inside an AsyncQueue task -----------------------------------------------------------


class TestAsyncCallsFromInside:
    @pytest.mark.parametrize("call", ["join", "run", "shutdown"])
    async def test_async_task_calling_a_blocking_method_fails_instead_of_hanging(self, call):
        async with AsyncQueue(workers=1) as q:

            async def inner():
                await getattr(q, call)()

            result = await asyncio.wait_for(q.submit(inner).wait(), 10)
        assert result.status == "failed"
        assert isinstance(result.exception, RuntimeError)
        assert "own tasks" in str(result.exception)


# -- 6. Event-loop moves --------------------------------------------------------------------------------


class TestLoopMoves:
    def test_a_queue_busy_on_an_open_loop_refuses_another(self):
        q = AsyncQueue(workers=1, mode="infinite")
        first = asyncio.new_event_loop()
        try:
            first.run_until_complete(q.start())  # Its worker now lives on a loop that stays open.

            async def elsewhere():
                await q.start()

            with pytest.raises(RuntimeError, match="cannot switch event loops"):
                asyncio.run(elsewhere())
        finally:
            first.run_until_complete(asyncio.wait_for(q.shutdown(force=True), 10))
            first.close()
        assert q.closed

    @pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
    def test_a_task_stranded_on_a_closed_loop_is_recorded_as_cancelled(self):
        q = AsyncQueue(workers=1)
        first = asyncio.new_event_loop()

        async def begin():
            await q.start()
            handle = q.submit(asyncio.sleep, 30)
            await asyncio.sleep(0.01)  # The worker has started it.
            return handle

        stranded = first.run_until_complete(begin())
        first.close()  # Closed without cancelling anything: the task can never finish there.

        async def again():
            q.submit(adouble, 5)
            return await asyncio.wait_for(q.run(), 10)

        summary = asyncio.run(again())
        assert stranded.cancelled()
        assert "event loop was closed" in stranded.result().message
        assert (summary.succeeded, summary.cancelled) == (1, 1)
        del first
        gc.collect()  # The abandoned tasks complain as they are collected; keep that inside this test.


# -- 7. Validation ---------------------------------------------------------------------------------------


class TestValidationGaps:
    def test_group_of_a_callable_needs_its_inputs(self):
        q = ThreadQueue(workers=1)
        with pytest.raises(TypeError, match="needs the inputs"):
            q.group(double)
        assert q.pending_count == 0
        q.shutdown()

    @pytest.mark.parametrize(("argument", "value"), [("size", 1.5), ("size", True), ("burst", 2.0), ("burst", "2")])
    def test_size_and_burst_must_be_ints(self, argument, value):
        with pytest.raises(TypeError, match=argument):
            ThreadQueue(**{argument: value})

    @pytest.mark.parametrize("value", [float("inf"), float("nan")])
    def test_queue_timeout_must_be_finite(self, value):
        with pytest.raises(ValueError, match="finite"):
            AsyncQueue(timeout=value)

    def test_version_is_the_installed_distributions(self):
        from importlib.metadata import version

        import osiiso

        assert osiiso.__version__ == version("osiiso")


# -- 8. Checkpoint ----------------------------------------------------------------------------------------


class TestCheckpointGaps:
    def test_opening_retries_while_the_store_is_locked(self, tmp_path, monkeypatch):
        refusals = []

        class Busy(sqlite3.Connection):
            def execute(self, sql, *args):
                if sql.startswith("PRAGMA journal_mode") and len(refusals) < 3:
                    refusals.append(sql)
                    raise sqlite3.OperationalError("database is locked")
                return super().execute(sql, *args)

        connect = sqlite3.connect
        monkeypatch.setattr(sqlite3, "connect", lambda *args, **kwargs: connect(*args, factory=Busy, **kwargs))
        with Checkpoint(tmp_path / "cp.sqlite") as cp:
            assert cp.record("n", "k", 1)
            assert cp.lookup("n", ["k"])["k"].value == 1
        assert len(refusals) == 3

    def test_opening_gives_up_on_a_store_that_stays_locked(self, tmp_path, monkeypatch):
        closed = []

        class Locked(sqlite3.Connection):
            def execute(self, sql, *args):
                raise sqlite3.OperationalError("database is locked")

            def close(self):
                closed.append(True)
                super().close()

        connect = sqlite3.connect
        monkeypatch.setattr(sqlite3, "connect", lambda *args, **kwargs: connect(*args, factory=Locked, **kwargs))
        monkeypatch.setattr("osiiso.checkpoint._OPEN_PATIENCE", 0.2)
        start = time.perf_counter()
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            Checkpoint(tmp_path / "cp.sqlite")
        assert time.perf_counter() - start < 5
        assert closed == [True]

    @pytest.mark.parametrize("refused", ["BEGIN IMMEDIATE", "INSERT INTO completions_upgrade", "ALTER TABLE"])
    def test_a_1_1_store_that_cannot_be_altered_still_resumes_and_records(self, tmp_path, monkeypatch, refused):
        path = tmp_path / "old.sqlite"
        db = sqlite3.connect(path)
        db.executescript(
            "CREATE TABLE completions (namespace TEXT NOT NULL, key TEXT NOT NULL, value BLOB, encoding TEXT NOT NULL, "
            "name TEXT, recorded_at REAL NOT NULL, PRIMARY KEY (namespace, key)) WITHOUT ROWID;"
            "INSERT INTO completions VALUES ('double', '1', '2', 'json', 'double', 0.0);"
        )
        db.commit()
        db.close()

        class ReadOnlySchema(sqlite3.Connection):
            def execute(self, sql, *args):
                if sql.startswith(refused):
                    raise sqlite3.OperationalError("attempt to write a readonly database")
                return super().execute(sql, *args)

        connect = sqlite3.connect
        monkeypatch.setattr(sqlite3, "connect", lambda *args, **kwargs: connect(*args, factory=ReadOnlySchema, **kwargs))
        calls = []

        def double(x):  # Shadows the module-level helper on purpose: same bare name, as in 1.1.
            calls.append(x)
            return x * 2

        for _ in range(2):
            with Checkpoint(path) as cp:
                assert tmap(double, [1, 2], checkpoint=cp) == (2, 4)
        assert calls == [2]

    def test_a_1_1_store_gains_the_origin_column_and_new_rows_use_it(self, tmp_path):
        path = tmp_path / "old.sqlite"
        db = sqlite3.connect(path)
        db.executescript(
            "CREATE TABLE completions (namespace TEXT NOT NULL, key TEXT NOT NULL, value BLOB, encoding TEXT NOT NULL, "
            "name TEXT, recorded_at REAL NOT NULL, PRIMARY KEY (namespace, key)) WITHOUT ROWID;"
            "INSERT INTO completions VALUES ('double', '1', '2', 'json', 'double', 0.0);"
        )
        db.commit()
        db.close()
        with Checkpoint(path) as cp:
            assert tmap(double, [1, 2], checkpoint=cp) == (2, 4)
        db = sqlite3.connect(path)
        key_columns = {row[1] for row in db.execute("PRAGMA table_info(completions)") if row[5]}
        origins = dict(db.execute("SELECT key, origin FROM completions"))
        version = db.execute("PRAGMA user_version").fetchone()[0]
        db.close()
        assert key_columns == {"namespace", "key", "origin"}  # Upgraded: one row per input and per callable.
        assert version == 2
        assert origins["1"] == ""  # Written by 1.1, so its origin is unknown: any callable of that name may resume from it.
        assert origins["2"].endswith(".double")

    async def test_bare_awaitables_in_a_group_need_a_key(self, tmp_path):
        coroutine = adouble(1)
        q = AsyncQueue(workers=1)
        try:
            with Checkpoint(tmp_path / "cp.sqlite") as cp:
                with pytest.raises(ValueError, match="bare awaitable"):
                    q.group([(coroutine,)], checkpoint=cp, namespace="n")
        finally:
            coroutine.close()
        assert q.pending_count == 0

    def test_path_may_be_any_path_like_object(self, tmp_path):
        class Location:
            def __init__(self, path):
                self._path = str(path)

            def __fspath__(self):
                return self._path

        with Checkpoint(Location(tmp_path / "cp.sqlite")) as cp:
            assert cp.path == str(tmp_path / "cp.sqlite")
            assert cp.record("n", "k", 1)
        assert (tmp_path / "cp.sqlite").is_file()


# -- 9. Sharper versions of pins that an earlier form of test_regressions.py could not hold -------------


class TestSharperPins:
    async def test_fail_first_survives_a_callback_that_cancels_a_sibling(self):
        async def boom():
            raise ValueError("first")

        seen = []
        q = AsyncQueue(workers=1, fail_policy="fail_first", on_complete=lambda result: seen.append(result.status))
        failed = q.submit(boom)
        b = q.submit(adouble, 1)
        c = q.submit(adouble, 2)
        b.add_done_callback(lambda _: c.cancel())
        fired = []
        failed.add_done_callback(fired.append)
        summary = await asyncio.wait_for(q.run(), 10)
        assert (summary.failed, summary.cancelled) == (1, 2)
        # 1.1 raised KeyError out of the abort: the failed task's own callbacks and hook never ran, and its worker died.
        assert fired == [failed]
        assert sorted(seen) == ["cancelled", "cancelled", "failed"]
        await q.shutdown()

    async def test_cancel_keeps_its_shutdown_task_alive(self):
        q = AsyncQueue(workers=1, mode="infinite")
        await q.start()
        q.submit(asyncio.sleep, 30)
        await asyncio.sleep(0)
        task = q.cancel()
        assert q._closer is task  # Held by the queue: the loop itself only holds its tasks weakly.
        del task
        await asyncio.wait_for(q.run(), 10)
        assert q.closed

    @pytest.mark.parametrize("call", ["join", "run", "shutdown", "reset"])
    def test_thread_task_calling_a_blocking_method_fails_instead_of_hanging(self, call):
        with ThreadQueue(workers=1) as q:
            result = q.submit(lambda: getattr(q, call)()).wait(10)
        assert result.status == "failed"
        assert isinstance(result.exception, RuntimeError)
        assert f"{call}() was called from one of the queue's own tasks" in str(result.exception)


# -- 10. The sliced waits, forced on wherever the suite runs ------------------------------------------


class TestSlicedWaits:
    @pytest.fixture(autouse=True)
    def slices(self, monkeypatch):
        import osiiso.group
        import osiiso.handle
        import osiiso.sync

        for module in (osiiso.handle, osiiso.sync, osiiso.group):
            monkeypatch.setattr(module, "_SLICE", 0.01)

    def test_handle_wait_times_out_and_returns(self):
        release = threading.Event()
        with ThreadQueue(workers=1) as q:
            handle = q.submit(release.wait, 30)
            start = time.perf_counter()
            with pytest.raises(TimeoutError):
                handle.wait(0.05)
            assert time.perf_counter() - start >= 0.04
            release.set()
            assert handle.wait(10).value is True

    def test_run_times_out_in_both_modes(self):
        release = threading.Event()
        q = ThreadQueue(workers=1)
        q.submit(release.wait, 30)
        summary = within(10, q.run, 0.05)
        release.set()
        assert summary.timed_out and summary.cancelled == 1
        within(10, q.shutdown)
        served = ThreadQueue(workers=1, mode="infinite")
        assert within(10, served.run, 0.05).timed_out
        within(10, served.shutdown)

    def test_iter_completed_times_out_and_yields(self):
        release = threading.Event()
        with ThreadQueue(workers=2) as q:
            slow = q.submit(release.wait, 30)
            fast = q.submit(double, 1)
            order = []
            with pytest.raises(TimeoutError):
                for handle in iter_completed([slow, fast], timeout=0.2):
                    order.append(handle)
            assert order == [fast]
            release.set()
            assert list(iter_completed([slow, fast], timeout=10))[-1] is slow

    def test_a_producer_blocked_on_a_full_queue_is_admitted_when_room_frees(self):
        release = threading.Event()
        q = ThreadQueue(workers=1, size=1)
        q.start()
        q.submit(release.wait, 30)
        admitted = []
        producer = threading.Thread(target=lambda: admitted.append(q.submit(double, 4)), daemon=True)
        producer.start()
        time.sleep(0.05)
        assert admitted == []  # Still waiting for room.
        release.set()
        producer.join(10)
        assert admitted and admitted[0].wait(10).value == 8
        within(10, q.shutdown)
