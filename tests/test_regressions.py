"""Regression tests for the defects fixed in the 1.2 pre-release audit.

Each class pins one defect.  On the 1.1 engine the test fails outright or
trips its watchdog (nothing here may hang the suite).
"""

from __future__ import annotations

import asyncio
import contextvars
import decimal
import gc
import json
import logging
import os
import pickle
import re
import subprocess
import sys
import threading
import time
import warnings
from functools import partial
from pathlib import Path, PurePosixPath

import pytest

from osiiso import (
    AsyncQueue,
    Checkpoint,
    ClosedError,
    ExecutionError,
    ProcessQueue,
    QueueFullError,
    SharedQueue,
    TaskOptions,
    TaskResult,
    ThreadQueue,
    as_completed,
    iter_completed,
    tmap,
)
from osiiso.checkpoint import Hit
from osiiso.processqueue import _RemoteTraceback, _Slot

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
    """Names of osiiso threads started since *before* (a set from ``threading.enumerate()``)."""
    return sorted(t.name for t in threading.enumerate() if t not in before and t.name.startswith("osiiso"))


def double(x):
    return x * 2


async def adouble(x):
    return x * 2


class Unprintable(Exception):
    def __str__(self):
        raise RuntimeError("no message for you")


class Unrebuildable(Exception):
    """Pickles by its message alone, which its two-argument __init__ cannot be rebuilt from."""

    def __init__(self, code, detail):
        super().__init__(f"{code}: {detail}")
        self.code = code


# Module-level helpers for ProcessQueue (they must be picklable).
def raise_unrebuildable():
    raise Unrebuildable(404, "nope")


def raise_value_error():
    raise ValueError("remote boom")


def raise_nested():
    raise ExecutionError((TaskResult(task_id="t", name="inner", status="failed"),))


def pid_of():
    return os.getpid()


def slow_start():
    time.sleep(0.6)


def quick(x):
    return x + 1


class TestTeardown:
    def test_asyncio_run_returns_when_the_queue_was_never_shut_down(self):
        async def forever():
            await asyncio.sleep(60)

        async def main():
            q = AsyncQueue(workers=1, mode="infinite")
            await q.start()
            q.submit(forever)
            await asyncio.sleep(0.05)

        within(10, asyncio.run, main())

    def test_a_queue_abandoned_by_a_closed_loop_can_be_used_again(self):
        q = AsyncQueue(workers=1, mode="infinite")

        async def abandon():
            await q.start()
            handle = q.submit(asyncio.sleep, 60)
            await asyncio.sleep(0.05)
            return handle

        handle = within(10, asyncio.run, abandon())
        assert handle.cancelled()

        async def again():
            q.submit(adouble, 5)
            await asyncio.wait_for(q.join(), 10)
            await asyncio.wait_for(q.shutdown(), 10)

        asyncio.run(again())
        assert [r.value for r in q.results if r.status == "succeeded"] == [10]


class TestSubmitWhileStopping:
    async def test_async_queue_keeps_track_of_its_workers(self):
        q = AsyncQueue(workers=2)
        late = []
        purge = q._purge_ready

        def purge_after_a_late_submit():
            if not late:
                late.append(q.submit(adouble, 21))  # Lands after the workers exited, before run() returns.
            purge()

        q._purge_ready = purge_after_a_late_submit
        q.map(adouble, range(4))
        first = await asyncio.wait_for(q.run(), 10)
        assert first.total_submitted == 4
        assert not [t for t in asyncio.all_tasks() if t.get_name().startswith("osiiso-worker")]
        second = await asyncio.wait_for(q.run(), 10)
        assert second.values == (42,)
        await asyncio.wait_for(q.shutdown(), 10)

    def test_thread_queue_keeps_track_of_its_workers(self):
        before = set(threading.enumerate())
        q = ThreadQueue(workers=2)
        late = []
        purge = q._purge_ready

        def purge_after_a_late_submit():
            if not late:
                late.append(q.submit(double, 21))
            purge()

        q._purge_ready = purge_after_a_late_submit
        q.map(double, range(4))
        first = within(10, q.run)
        assert first.total_submitted == 4
        time.sleep(0.1)
        assert not [name for name in new_osiiso_threads(before) if "worker" in name]
        second = within(10, q.run)
        assert second.values == (42,)
        within(10, q.shutdown)


class TestShutdownFromAHook:
    def test_force_shutdown_from_a_hook_leaves_no_thread_behind(self):
        before = set(threading.enumerate())
        holder = {}

        def on_complete(result):
            if result.value == 0:
                holder["q"].shutdown(force=True)

        q = ThreadQueue(workers=2, on_complete=on_complete)
        holder["q"] = q
        q.start()
        q.submit(double, 0)
        deadline = time.perf_counter() + 10
        left = ["unknown"]
        while time.perf_counter() < deadline and (left or not q.closed):
            time.sleep(0.02)
            left = new_osiiso_threads(before)
        assert q.closed
        assert left == []

    def test_two_hooks_stopping_the_queue_at_once_do_not_wait_for_each_other(self):
        before = set(threading.enumerate())
        holder = {}
        release = threading.Event()

        def on_complete(result):
            if result.status == "failed":
                holder["q"].shutdown(force=True)

        def boom():
            release.wait(10)
            raise ValueError("both workers fail together")

        q = holder["q"] = ThreadQueue(workers=2, on_complete=on_complete)
        q.start()
        q.submit(boom)
        q.submit(boom)
        release.set()
        deadline = time.perf_counter() + 15
        left = ["unknown"]
        while time.perf_counter() < deadline and (left or not q.closed):
            time.sleep(0.02)
            left = new_osiiso_threads(before)
        assert q.closed
        assert left == []

    def test_reset_right_after_a_hook_stopped_the_queue(self):
        holder = {}

        def on_complete(result):
            holder["q"].shutdown(force=True)

        q = holder["q"] = ThreadQueue(workers=1, mode="infinite", on_complete=on_complete)
        q.submit(double, 1)
        within(10, q.run)  # Returns as soon as the hook has shut the queue down; its worker is still unwinding.
        within(10, q.reset)
        assert not q.closed
        within(10, q.shutdown)


class TestResetDuringShutdown:
    async def test_async_reset_refuses_while_a_graceful_shutdown_drains(self):
        q = AsyncQueue(workers=1)
        await q.start()
        q.submit(asyncio.sleep, 0.2)
        closing = asyncio.create_task(q.shutdown())
        await asyncio.sleep(0.05)  # The shutdown is now waiting for the sleep to finish.
        with pytest.raises(RuntimeError, match="shutdown"):
            q.reset()  # It used to reopen the queue, and a task submitted then was stranded once the shutdown closed it.
        await asyncio.wait_for(closing, 10)
        assert q.closed and q.pending_count == 0
        q.reset()  # Fine once the shutdown is over.
        assert not q.closed

    def test_thread_reset_refuses_while_a_graceful_shutdown_drains(self):
        release = threading.Event()
        q = ThreadQueue(workers=1)
        q.start()
        q.submit(release.wait, 10)
        closing = threading.Thread(target=q.shutdown, daemon=True)
        closing.start()
        deadline = time.perf_counter() + 5
        while not q._shutting_down and time.perf_counter() < deadline:
            time.sleep(0.01)
        try:
            with pytest.raises(RuntimeError, match="shutdown"):
                q.reset()
        finally:
            release.set()
            closing.join(10)
        assert q.closed and q.pending_count == 0
        q.reset()
        assert not q.closed


class TestStartWhileStopping:
    def test_join_from_another_thread_while_run_is_stopping_its_workers(self):
        q = ThreadQueue(workers=2)
        closing = threading.Event()
        close = q._close_worker_ctx

        def slow_close(wctx):
            closing.set()
            time.sleep(0.3)  # Hold the workers in their exit path: they have taken their stop sentinels.
            close(wctx)

        q._close_worker_ctx = slow_close
        q.map(double, range(4))
        runner = threading.Thread(target=q.run, daemon=True)
        runner.start()
        assert closing.wait(10)
        late = q.submit(double, 21)
        within(10, q.join)  # The exiting workers used to count as capacity, so nothing ever ran this task.
        assert late.result().value == 42
        runner.join(10)
        assert not runner.is_alive()
        within(10, q.shutdown)


class TestTwoEventLoops:
    def test_one_queue_driven_by_two_event_loops(self):
        q = AsyncQueue(workers=2)

        async def drive(n):
            q.map(adouble, range(n))
            return await asyncio.wait_for(q.run(), 10)

        assert asyncio.run(drive(3)).succeeded == 3
        assert asyncio.run(drive(4)).succeeded == 4

    def test_pending_and_delayed_work_moves_to_the_next_loop(self):
        q = AsyncQueue(workers=1)

        async def first():
            q.submit(adouble, 0)
            await asyncio.wait_for(q.run(), 10)

        asyncio.run(first())
        q.submit(adouble, 1)  # Submitted with no loop running.
        q.submit(adouble, 2, delay=0.05)

        async def second():
            return await asyncio.wait_for(q.run(), 10)

        assert sorted(asyncio.run(second()).values) == [2, 4]

    @pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
    def test_a_run_stranded_on_a_hand_closed_loop_does_not_block_the_next(self):
        async def boom():
            raise ValueError("fails first")

        q = AsyncQueue(workers=1)
        first = asyncio.new_event_loop()

        async def begin():
            q.submit(asyncio.sleep, 60)
            return first.create_task(q.run(fail_policy="fail_first"))  # Kept alive below, so never collected.

        stranded = first.run_until_complete(begin())
        first.run_until_complete(asyncio.sleep(0.05))  # run() is now suspended, waiting for the sleep.
        first.close()  # By hand, with that run() still suspended on it.

        async def again():
            q.submit(boom)
            q.submit(adouble, 4)  # Under the queue's own "continue" policy this survives the failure before it.
            return await asyncio.wait_for(q.run(), 10)

        summary = asyncio.run(again())  # Used to raise "run() is already in progress" forever after.
        assert summary.values == (8,)
        del stranded
        gc.collect()  # The stranded run() is cleaned up only now: that must not disturb the queue.
        assert asyncio.run(again()).values == (8,)

    def test_shutdown_from_another_loop_refuses_instead_of_hanging(self):
        q = AsyncQueue(workers=2)
        home = asyncio.new_event_loop()
        try:
            home.run_until_complete(q.start())  # The workers live on `home`, which stays open.

            async def elsewhere():
                await asyncio.wait_for(q.shutdown(), 10)

            with pytest.raises(RuntimeError, match="another event loop"):
                asyncio.run(elsewhere())
        finally:
            home.run_until_complete(asyncio.wait_for(q.shutdown(), 10))
            home.close()
        assert q.closed

    def test_shared_queue_whose_loop_moved_to_another_thread(self):
        q = SharedQueue(workers=1, mode="infinite")
        loop = asyncio.new_event_loop()
        loop.run_until_complete(q.start())  # Bound while the loop ran on this thread ...
        runner = threading.Thread(target=loop.run_forever, daemon=True)
        runner.start()  # ... which it no longer does.
        try:

            async def from_the_loop():
                return q.submit(double, 2)

            own = asyncio.run_coroutine_threadsafe(from_the_loop(), loop).result(10)  # Used to deadlock the loop.
            assert asyncio.run_coroutine_threadsafe(own.wait(), loop).result(10).value == 4
            foreign = q.submit(double, 3)  # This thread is now a foreign one: the call is marshalled.
            assert asyncio.run_coroutine_threadsafe(foreign.wait(), loop).result(10).value == 6
        finally:
            asyncio.run_coroutine_threadsafe(q.shutdown(force=True), loop).result(10)
            loop.call_soon_threadsafe(loop.stop)
            runner.join(10)
            loop.close()


class TestAbortReentrancy:
    async def test_run_timeout_survives_a_callback_that_cancels_a_sibling(self):
        q = AsyncQueue(workers=1)
        q.submit(asyncio.sleep, 30)
        b = q.submit(adouble, 1)
        c = q.submit(adouble, 2)
        b.add_done_callback(lambda _: c.cancel())
        summary = await asyncio.wait_for(q.run(timeout=0.1), 10)
        assert summary.timed_out
        assert summary.cancelled == 3
        await q.shutdown()

    async def test_fail_first_survives_a_callback_that_cancels_a_sibling(self):
        async def boom():
            raise ValueError("first")

        q = AsyncQueue(workers=1, fail_policy="fail_first")
        q.submit(boom)
        b = q.submit(adouble, 1)
        c = q.submit(adouble, 2)
        d = q.submit(adouble, 3)  # Withdrawn after c: the abort must get this far.
        b.add_done_callback(lambda _: c.cancel())
        summary = await asyncio.wait_for(q.run(), 10)
        assert (summary.failed, summary.cancelled) == (1, 3)
        assert d.cancelled()
        await q.shutdown()

    async def test_reset_survives_a_callback_that_cancels_a_sibling(self):
        q = AsyncQueue(workers=1)
        b = q.submit(adouble, 1)
        c = q.submit(adouble, 2)
        b.add_done_callback(lambda _: c.cancel())
        q.reset()
        assert b.cancelled() and c.cancelled()


class TestIdleSignal:
    async def test_run_waits_for_delayed_work_submitted_by_on_complete(self):
        holder = {}

        def on_complete(result):
            if result.value == 2:
                holder["q"].submit(adouble, 10, delay=0.1)

        q = holder["q"] = AsyncQueue(workers=1, on_complete=on_complete)
        q.submit(adouble, 1)
        summary = await asyncio.wait_for(q.run(), 10)
        assert sorted(summary.values) == [2, 20]

    async def test_run_waits_for_delayed_work_submitted_by_a_coroutine_awaiting_a_handle(self):
        q = AsyncQueue(workers=1)
        first = q.submit(adouble, 1)

        async def chain():
            await first
            q.submit(adouble, 10, delay=0.1)

        chained = asyncio.create_task(chain())
        summary = await asyncio.wait_for(q.run(), 10)
        await chained
        assert sorted(summary.values) == [2, 20]

    async def test_join_waits_for_work_submitted_by_on_complete(self):
        holder = {}

        def on_complete(result):
            if result.value == 2:
                holder["follow_up"] = holder["q"].submit(adouble, 10)

        q = holder["q"] = AsyncQueue(workers=1, on_complete=on_complete)
        q.submit(adouble, 1)
        await asyncio.wait_for(q.join(), 10)
        assert holder["follow_up"].done()
        await q.shutdown()

    async def test_run_timeout_covers_work_submitted_by_on_complete(self):
        holder = {}

        def on_complete(result):
            if result.value == 2:
                holder["q"].submit(asyncio.sleep, 30)

        q = holder["q"] = AsyncQueue(workers=1, on_complete=on_complete)
        q.submit(adouble, 1)
        start = time.perf_counter()
        summary = await asyncio.wait_for(q.run(timeout=0.3), 20)
        assert summary.timed_out
        assert time.perf_counter() - start < 10


class TestRunSummaryWindow:
    @pytest.mark.parametrize("count", [50, 3000])
    def test_tasks_that_finished_before_run_are_in_the_summary(self, count):
        with ThreadQueue(workers=4) as q:
            q.map(double, range(count))
            time.sleep(0.05)  # The workers are already running; let them get ahead of run().
            summary = q.run()
        assert summary.total_submitted == count
        assert len(summary.values) == count

    def test_strict_sees_a_failure_that_predates_run(self):
        def boom():
            raise ValueError("early")

        with ThreadQueue(workers=1) as q:
            q.submit(boom).wait(10)
            with pytest.raises(ExecutionError):
                q.run(strict=True)

    async def test_async_tasks_awaited_before_run_are_in_the_summary(self):
        async with AsyncQueue(workers=2) as q:
            await q.submit(adouble, 1)
            q.submit(adouble, 2)
            summary = await q.run()
        assert sorted(summary.values) == [2, 4]

    def test_each_result_is_reported_by_exactly_one_run(self):
        with ThreadQueue(workers=2) as q:
            q.map(double, range(5))
            first = q.run()
            q.map(double, range(3))
            second = q.run()
        assert (first.total_submitted, second.total_submitted) == (5, 3)

    def test_clear_results_starts_the_window_afresh(self):
        with ThreadQueue(workers=2) as q:
            q.map(double, range(5))
            q.run()
            q.clear_results()
            q.map(double, range(2))
            assert q.run().total_submitted == 2


class TestContextVars:
    async def test_each_task_runs_in_its_submitters_context(self):
        seen = {}

        async def who(tag):
            seen[tag] = user.get()

        async with AsyncQueue(workers=1) as q:  # One worker serves both "requests".

            async def request(name):
                user.set(name)
                await q.submit(who, name)

            await asyncio.gather(asyncio.create_task(request("alice")), asyncio.create_task(request("bob")))
        assert seen == {"alice": "alice", "bob": "bob"}

    async def test_sync_callables_see_the_submitters_context(self):
        async with AsyncQueue(workers=1) as q:  # The worker exists from here on, created before the variable is set.
            token = user.set("carol")
            try:
                assert (await q.submit(user.get)).value == "carol"
            finally:
                user.reset(token)

    async def test_shared_queue_carries_the_producer_threads_context(self):
        async with SharedQueue(workers=1) as q:
            box = {}

            def producer():
                user.set("dave")
                box["handle"] = q.submit(user.get)

            await asyncio.to_thread(producer)
            assert (await box["handle"]).value == "dave"


class TestThreadAffinity:
    async def test_async_queue_refuses_a_submit_from_another_thread(self):
        async with AsyncQueue(workers=1) as q:
            with pytest.raises(RuntimeError, match="SharedQueue"):
                await asyncio.to_thread(q.submit, double, 1)
            assert q.pending_count == 0


class TestCallsFromInside:
    async def test_async_task_calling_join_fails_instead_of_hanging(self):
        async with AsyncQueue(workers=1) as q:

            async def inner():
                await q.join()

            result = await asyncio.wait_for(q.submit(inner).wait(), 10)
        assert result.status == "failed"
        assert isinstance(result.exception, RuntimeError)

    async def test_async_task_can_force_shutdown_its_own_queue(self):
        q = AsyncQueue(workers=1, mode="infinite")

        async def stop():
            await q.shutdown(force=True)
            await asyncio.sleep(30)

        q.submit(stop)
        await asyncio.wait_for(q.run(), 10)
        assert q.closed

    def test_hook_calling_join_is_refused_and_logged(self, caplog):
        holder = {}

        def on_complete(result):
            holder["q"].join()

        q = holder["q"] = ThreadQueue(workers=1, on_complete=on_complete)
        q.submit(double, 1)
        with caplog.at_level(logging.ERROR, logger="osiiso"):
            summary = within(10, q.run)
        assert summary.succeeded == 1
        assert any("on_complete" in record.getMessage() for record in caplog.records)
        within(10, q.shutdown)

    def test_callback_on_a_foreign_thread_cannot_reset_the_queue(self):
        q = ThreadQueue(workers=1)
        handle = q.submit(double, 1)  # Never started, so it stays queued until cancelled below.
        refused = []

        def callback(_):
            try:
                q.reset()
            except RuntimeError as exc:
                refused.append(exc)

        handle.add_done_callback(callback)
        assert within(10, handle.cancel) is True
        assert refused
        within(10, q.shutdown)


class TestCompletionOrder:
    async def test_order_holds_for_a_slow_consumer(self):
        async def nap(i):
            await asyncio.sleep(0.01 * i)
            return i

        async with AsyncQueue(workers=20) as q:
            handles = q.map(nap, [9, 3, 7, 1, 5, 8, 2, 6, 4, 0])
            stamps = []
            async for handle in as_completed(handles):
                stamps.append(handle.result().finished_at)
                await asyncio.sleep(0.03)  # Several tasks finish between two wake-ups.
        assert len(stamps) == 10
        assert stamps == sorted(stamps)

    async def test_waiting_costs_one_callback_per_handle(self, monkeypatch):
        # The old implementation re-armed asyncio.wait() over every pending handle at each wake-up, and kept
        # one asyncio task per handle: 10,000 handles finishing one at a time took over a minute.
        waits, wait = [], asyncio.wait

        async def counting_wait(*args, **kwargs):
            waits.append(1)
            return await wait(*args, **kwargs)

        async with AsyncQueue(workers=1) as q:
            handles = q.map(adouble, range(500))
            tasks_before = len(asyncio.all_tasks())
            monkeypatch.setattr(asyncio, "wait", counting_wait)
            seen = 0
            async for _ in as_completed(handles):
                seen += 1
                assert len(asyncio.all_tasks()) <= tasks_before + 2  # No task per handle: just the queue's own.
            monkeypatch.undo()
        assert seen == 500
        assert waits == []

    async def test_finished_handles_come_out_oldest_first(self):
        async with AsyncQueue(workers=1) as q:
            handles = q.map(adouble, range(5))
            await q.join()
            order = [handle.value() async for handle in as_completed(reversed(handles))]
        assert order == [0, 2, 4, 6, 8]

    async def test_leaving_the_loop_early_is_safe(self):
        async with AsyncQueue(workers=2) as q:
            fast = q.submit(adouble, 1)
            slow = q.submit(asyncio.sleep, 30)
            async for handle in as_completed([slow, fast]):
                assert handle is fast
                break
            slow.cancel()

    def test_iter_completed_yields_finished_handles_oldest_first(self):
        with ThreadQueue(workers=1) as q:
            handles = q.map(double, range(5))
            q.join()
            assert [handle.value() for handle in iter_completed(reversed(handles), timeout=10)] == [0, 2, 4, 6, 8]


class TestSubmissionValidation:
    @pytest.mark.parametrize("bad", [None, 42, "name"])
    def test_thread_queue_refuses_a_non_callable(self, bad):
        q = ThreadQueue(workers=1)
        with pytest.raises(TypeError, match="callable"):
            q.submit(bad)
        assert q.pending_count == 0
        q.submit(double, 1)
        assert within(10, q.run).values == (2,)  # No worker was lost to a stray stop sentinel.
        within(10, q.shutdown)

    async def test_async_queue_refuses_a_non_callable(self):
        q = AsyncQueue(workers=1)
        with pytest.raises(TypeError, match="callable"):
            q.submit(None)
        q.submit(adouble, 1)
        assert (await asyncio.wait_for(q.run(), 10)).values == (2,)

    def test_opts_must_be_task_options(self):
        q = ThreadQueue(workers=1)
        with pytest.raises(TypeError, match="TaskOptions"):
            q.submit(double, 1, opts={"retries": 2})
        assert q.pending_count == 0
        q.shutdown()

    def test_coroutine_function_hooks_are_refused(self):
        async def hook(_):
            return None

        for name in ("on_start", "on_complete", "on_retry"):
            with pytest.raises(TypeError, match="coroutine function"):
                ThreadQueue(**{name: hook})
            with pytest.raises(TypeError, match="coroutine function"):
                AsyncQueue(**{name: hook})

    def test_coroutine_function_done_callback_is_refused(self):
        async def callback(_):
            return None

        q = ThreadQueue(workers=1)
        handle = q.submit(double, 1)
        with pytest.raises(TypeError, match="coroutine function"):
            handle.add_done_callback(callback)
        q.shutdown(force=True)

    def test_task_decorator_works_without_parentheses(self):
        with ThreadQueue(workers=1) as q:

            @q.task
            def triple(x):
                return x * 3

            assert triple(2).wait(10).value == 6
            assert [handle.wait(10).value for handle in triple.map([1, 2])] == [3, 6]

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("timeout", float("nan")),
            ("timeout", float("inf")),
            ("delay", float("inf")),
            ("retry_delay", float("nan")),
            ("backoff", float("inf")),
            ("run_at", float("nan")),
        ],
    )
    def test_non_finite_durations_are_refused(self, field, value):
        with pytest.raises(ValueError, match="finite"):
            TaskOptions(**{field: value})

    @pytest.mark.parametrize("value", [1.5, True, "3"])
    def test_retries_must_be_an_int(self, value):
        with pytest.raises(TypeError, match="retries"):
            TaskOptions(retries=value)

    def test_queue_sizes_must_be_ints_and_rates_finite(self):
        with pytest.raises(TypeError, match="workers"):
            ThreadQueue(workers="4")
        with pytest.raises(TypeError, match="workers"):
            ThreadQueue(workers=2.5)
        with pytest.raises(ValueError, match="finite"):
            ThreadQueue(rate=float("inf"))
        with pytest.raises(ValueError, match="finite"):
            ThreadQueue(workers=1).run(timeout=float("nan"))


class TestAllOrNothingBatches:
    def test_an_iterable_that_fails_part_way_leaves_nothing_queued(self):
        def rows():
            yield 1
            yield 2
            raise RuntimeError("row 3 could not be read")

        q = ThreadQueue(workers=1)
        with pytest.raises(RuntimeError, match="row 3"):
            q.map(double, rows())
        assert q.pending_count == 0
        assert [result.status for result in q.results] == ["cancelled", "cancelled"]
        q.shutdown()

    def test_map_streams_its_input_through_a_bounded_queue(self):
        produced = []
        release = threading.Event()

        def source():
            for i in range(6):
                produced.append(i)
                yield i

        def work(i):
            release.wait(10)
            return i

        with ThreadQueue(workers=1, size=2) as q:
            mapper = threading.Thread(target=lambda: q.map(work, source()), daemon=True)
            mapper.start()
            deadline = time.perf_counter() + 5
            while len(produced) < 3 and time.perf_counter() < deadline:
                time.sleep(0.01)
            time.sleep(0.2)  # Would a greedy reader take more? Give it the chance.
            read_ahead = len(produced)
            release.set()
            mapper.join(10)
            assert within(10, q.run).succeeded == 6
        assert read_ahead == 3  # Two admitted and one in hand: the queue's bound limits the reading.

    def test_an_entry_the_queue_cannot_run_admits_nothing(self):
        q = ThreadQueue(workers=1)
        with pytest.raises(TypeError):
            q.group([(double, 1), (double, 2), (adouble, 3)])
        assert q.pending_count == 0
        q.shutdown()

    async def test_an_invalid_bare_awaitable_admits_nothing(self):
        q = AsyncQueue(workers=1)
        coroutine = adouble(3)
        with pytest.raises(ValueError, match="bare awaitable"):
            q.group([(adouble, 1), (coroutine,)], retries=2)
        coroutine.close()
        assert q.pending_count == 0

    def test_admission_that_fails_part_way_is_rolled_back(self):
        q = ThreadQueue(workers=1)
        push, calls = q._push, []

        def refuse_the_third(fn, args, opts):
            calls.append(args)
            if len(calls) == 3:
                raise ClosedError("queue is not accepting tasks")
            return push(fn, args, opts)

        q._push = refuse_the_third
        with pytest.raises(ClosedError):
            q.map(double, range(5))
        assert q.pending_count == 0
        assert [result.status for result in q.results] == ["cancelled", "cancelled"]
        q.shutdown()

    def test_a_batch_from_inside_a_full_queue_admits_nothing(self):
        with ThreadQueue(workers=1, size=4) as q:

            def fan_out():
                try:
                    q.map(double, range(10))
                except QueueFullError:
                    return q.pending_count
                return "admitted"

            assert q.submit(fan_out).wait(10).value == 0


class TestUnprintableException:
    def test_thread_worker_survives(self):
        def boom():
            raise Unprintable

        with ThreadQueue(workers=1) as q:
            bad = q.submit(boom)
            good = q.submit(double, 2)
            within(10, q.run)
        assert bad.result().status == "failed"
        assert "Unprintable" in bad.result().message
        assert good.result().value == 4

    async def test_async_worker_survives(self):
        async def boom():
            raise Unprintable

        async with AsyncQueue(workers=1) as q:
            bad = q.submit(boom)
            good = q.submit(adouble, 2)
            await asyncio.wait_for(q.run(), 10)
        assert bad.result().status == "failed"
        assert "Unprintable" in bad.result().message
        assert good.result().value == 4


class TestExecutionError:
    def test_round_trips_through_pickle(self):
        error = ExecutionError((TaskResult(task_id="t", name="n", status="failed"),))
        clone = pickle.loads(pickle.dumps(error))
        assert isinstance(clone, ExecutionError)
        assert clone.results == error.results
        assert str(clone) == str(error)

    def test_raise_for_errors_chains_the_first_failure(self):
        def boom():
            raise ValueError("the real reason")

        with ThreadQueue(workers=1) as q:
            q.submit(boom)
            with pytest.raises(ExecutionError) as caught:
                q.run(strict=True)
        assert isinstance(caught.value.__cause__, ValueError)
        assert "the real reason" in str(caught.value.__cause__)


class TestProcessQueueReplies:
    def test_an_exception_that_cannot_be_rebuilt_is_named_and_the_subprocess_survives(self):
        with ProcessQueue(workers=1) as q:
            first = q.submit(pid_of)
            bad = q.submit(raise_unrebuildable)
            after = q.submit(pid_of)
            within(60, q.run)
        error = bad.result().exception
        assert isinstance(error, RuntimeError)
        assert "Unrebuildable" in str(error)
        assert "404: nope" in str(error)
        assert first.result().value == after.result().value  # The same subprocess served all three.

    def test_the_remote_traceback_is_chained(self):
        with ProcessQueue(workers=1) as q:
            handle = q.submit(raise_value_error)
            within(60, q.run)
        error = handle.result().exception
        assert isinstance(error, ValueError)
        assert isinstance(error.__cause__, _RemoteTraceback)
        assert "raise_value_error" in str(error.__cause__)

    def test_execution_error_crosses_the_process_boundary(self):
        with ProcessQueue(workers=1) as q:
            handle = q.submit(raise_nested)
            within(60, q.run)
        assert isinstance(handle.result().exception, ExecutionError)

    def test_a_timeout_is_not_charged_for_subprocess_start_up(self):
        # The initializer alone outlasts the limit: before, every task on a fresh subprocess timed out.
        with ProcessQueue(workers=1, initializer=slow_start) as q:
            handles = q.map(quick, range(3), timeout=0.3)
            summary = within(60, q.run)
        assert summary.succeeded == 3, [handle.result().message for handle in handles]

    def test_a_late_interrupt_cannot_reach_the_next_attempt(self):
        slot = _Slot(None, None, ())
        finished = slot.advance()
        slot.advance()  # That attempt ended ...
        slot.advance()  # ... and the next one began.
        slot.terminate(finished)
        assert not slot.stale
        slot.terminate(slot.attempt)
        assert slot.stale


class TestCheckpointSafety:
    def test_key_must_not_return_none(self, tmp_path):
        with Checkpoint(tmp_path / "cp.sqlite") as cp, ThreadQueue(workers=1) as q:
            with pytest.raises(TypeError, match="None"):
                q.map(double, [1, 2], checkpoint=cp, key=lambda entry: None)
            assert q.pending_count == 0

    def test_lambdas_in_a_group_need_a_key(self, tmp_path):
        entries = [(lambda: 1,), (lambda: 2,)]
        with Checkpoint(tmp_path / "cp.sqlite") as cp, ThreadQueue(workers=1) as q:
            with pytest.raises(ValueError, match="key="):
                q.group(entries, checkpoint=cp, namespace="n")
            group = q.group(entries, checkpoint=cp, namespace="n", key=entries.index)
            q.run()
            assert group.values() == (1, 2)

    def test_two_different_calls_that_would_share_a_key_are_refused(self, tmp_path):
        class Client:
            def __init__(self, env):
                self.env = env

            def fetch(self, what):
                return f"{self.env}:{what}"

        prod, staging = Client("prod"), Client("staging")
        with Checkpoint(tmp_path / "cp.sqlite") as cp, ThreadQueue(workers=1) as q:
            with pytest.raises(ValueError, match="share the checkpoint key"):
                q.group([(prod.fetch, "users"), (staging.fetch, "users")], checkpoint=cp, namespace="n")
            assert q.pending_count == 0
            twice = q.group([(prod.fetch, "users"), (prod.fetch, "users")], checkpoint=cp, namespace="n")
            q.run()
            assert twice.values() == ("prod:users", "prod:users")

    def test_partials_binding_values_resume_with_their_own_results(self, tmp_path):
        def scale(factor, x):
            return float(factor * x)

        entries = [(partial(scale, decimal.Decimal("1.5")), 2), (partial(scale, decimal.Decimal("2.5")), 2)]
        for _ in range(2):
            with Checkpoint(tmp_path / "cp.sqlite") as cp, ThreadQueue(workers=1) as q:
                group = q.group(entries, checkpoint=cp, namespace="n")
                q.run()
                assert group.values() == (3.0, 5.0)

    def test_bound_values_key_the_same_in_every_process(self, tmp_path):
        # Sets nested in containers and dataclasses print in string-hash order, which every process randomises.
        script = tmp_path / "keys.py"
        script.write_text(
            "from dataclasses import dataclass\n"
            "from functools import partial\n"
            "from osiiso.core import _call_keyable\n"
            "@dataclass(frozen=True)\n"
            "class Config:\n"
            "    fields: frozenset\n"
            "def job(*a, **k): pass\n"
            "fields = frozenset({'name', 'email', 'id', 'phone', 'zip', 'city'})\n"
            "print(_call_keyable(partial(job, Config(fields), (fields, 1), opts={'f': set(fields)}), ()))\n",
            encoding="utf-8",
        )
        env = {
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(Path(__file__).resolve().parents[1] / "src"), os.environ.get("PYTHONPATH", "")]),
        }
        keys = set()
        for seed in ("1", "2", "3"):
            env["PYTHONHASHSEED"] = seed
            keys.add(subprocess.run([sys.executable, str(script)], env=env, capture_output=True, text=True, check=True, timeout=60).stdout)
        assert len(keys) == 1, keys

    def test_bound_values_that_differ_get_different_keys(self):
        from osiiso.core import _bound_value

        class Session:
            pass

        long_a, long_b = re.compile("a" * 300 + "b"), re.compile("a" * 300 + "c")  # Their reprs are cut short alike.
        assert _bound_value(long_a) != _bound_value(long_b)
        assert _bound_value(PurePosixPath("dump at 0x1f")) != _bound_value(PurePosixPath("dump at 0x2e"))
        assert _bound_value((Session(), 1)) != _bound_value((Session(), 2))
        assert _bound_value([1, {2}]) != _bound_value((1, {2}))
        assert _bound_value(Session()) == _bound_value(Session()) == f"<{Session.__qualname__}>"  # A resource: keyed by type.

    def test_a_store_that_keeps_values_reruns_inputs_recorded_without_them(self, tmp_path):
        path = tmp_path / "cp.sqlite"
        with Checkpoint(path, store_values=False) as cp:
            assert tmap(double, [1, 2], checkpoint=cp) == (2, 4)
        with Checkpoint(path) as cp:
            assert tmap(double, [1, 2, 3], checkpoint=cp) == (2, 4, 6)
        with Checkpoint(path) as cp:
            assert tmap(double, [1, 2, 3], checkpoint=cp) == (2, 4, 6)

    async def test_a_restored_bare_coroutine_is_closed(self, tmp_path):
        def argument(entry):
            return entry[0].cr_frame.f_locals["x"]

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with Checkpoint(tmp_path / "cp.sqlite") as cp:
                for _ in range(2):
                    async with AsyncQueue(workers=1) as q:
                        group = q.group([(adouble(1),), (adouble(2),)], checkpoint=cp, namespace="n", key=argument)
                        await q.run()
                        assert await group.values() == (2, 4)
            gc.collect()
        assert not [w for w in caught if "never awaited" in str(w.message)]

    def test_a_store_closed_too_early_reports_it_once_not_once_per_task(self, tmp_path, caplog):
        cp = Checkpoint(tmp_path / "cp.sqlite")
        q = ThreadQueue(workers=2)
        q.map(double, range(50), checkpoint=cp)
        cp.close()
        with caplog.at_level(logging.ERROR, logger="osiiso"):
            within(20, q.run)
            within(20, q.shutdown)
        reports = [record for record in caplog.records if "could not be recorded" in record.getMessage()]
        assert 1 <= len(reports) <= 2
        assert not any(record.exc_info for record in reports)

    def test_path_may_be_a_path_object(self, tmp_path):
        with Checkpoint(tmp_path / "cp.sqlite") as cp:
            assert cp.path == str(tmp_path / "cp.sqlite")

    def test_two_functions_with_one_name_do_not_restore_each_other(self, tmp_path, caplog):
        def users():
            def load(i):
                return f"user-{i}"

            return load

        def orders():
            def load(i):
                return f"order-{i}"

            return load

        with Checkpoint(tmp_path / "cp.sqlite") as cp:
            assert tmap(users(), [1, 2], checkpoint=cp) == ("user-1", "user-2")
            with caplog.at_level(logging.WARNING, logger="osiiso"):
                assert tmap(orders(), [1, 2], checkpoint=cp) == ("order-1", "order-2")
            assert any("recorded by" in record.getMessage() for record in caplog.records)
            assert tmap(orders(), [1, 2], checkpoint=cp, namespace="orders") == ("order-1", "order-2")

    def test_a_subclass_with_a_store_of_its_own_works_as_in_1_1(self):
        class DictStore(Checkpoint):
            """Keeps completions in a dict: overrides lookup() and record(), and never opens SQLite."""

            def __init__(self):  # Deliberately does not call Checkpoint.__init__.
                self.rows = {}

            def lookup(self, namespace, keys):
                return {k: Hit(self.rows[(namespace, k)], True) for k in keys if (namespace, k) in self.rows}

            def record(self, namespace, key, value=None, *, name=None):
                self.rows[(namespace, key)] = value
                return True

        store = DictStore()
        assert tmap(double, [1, 2, 3], checkpoint=store) == (2, 4, 6)
        with ThreadQueue(workers=1) as q:
            group = q.group(double, [1, 2, 3, 4], checkpoint=store)
            q.run()
        assert group.values() == (2, 4, 6, 8)
        assert [h.attempts for h in group.handles] == [0, 0, 0, 1]  # The first three were restored.

    def test_a_lookup_of_your_own_inside_a_queue_lookup_is_not_filtered(self, tmp_path):
        inner = {}

        def other(x):
            return x

        def decode(blob):
            if "armed" in inner and "seen" not in inner:
                inner["seen"] = sorted(cp.lookup("other", ["1", "2"]))  # Asked while a queue is looking up `double`.
            return json.loads(blob)

        with Checkpoint(tmp_path / "cp.sqlite", decoder=decode) as cp:
            tmap(other, [1, 2], checkpoint=cp)
            tmap(double, [1], checkpoint=cp)
            inner["armed"] = True
            assert tmap(double, [1], checkpoint=cp) == (2,)
        assert inner["seen"] == ["1", "2"]

    def test_an_explicit_namespace_survives_a_rename(self, tmp_path):
        calls = []

        def old_name(i):
            calls.append(i)
            return i * 10

        def new_name(i):
            calls.append(i)
            return i * 10

        with Checkpoint(tmp_path / "cp.sqlite") as cp:
            assert tmap(old_name, [1, 2], checkpoint=cp, namespace="scale") == (10, 20)
            assert tmap(new_name, [1, 2], checkpoint=cp, namespace="scale") == (10, 20)
        assert calls == [1, 2]  # The second pass restored both: the caller named the namespace.

    def test_a_store_written_by_1_1_is_upgraded_in_place_and_still_resumes(self, tmp_path):
        import sqlite3

        path = tmp_path / "old.sqlite"
        db = sqlite3.connect(path)
        db.executescript(
            "CREATE TABLE completions (namespace TEXT NOT NULL, key TEXT NOT NULL, value BLOB, encoding TEXT NOT NULL, "
            "name TEXT, recorded_at REAL NOT NULL, PRIMARY KEY (namespace, key)) WITHOUT ROWID;"
            "INSERT INTO completions VALUES ('double', '1', '2', 'json', 'double', 0.0);"
        )
        db.commit()
        db.close()
        calls = []

        def double(x):  # Shadows the module-level helper on purpose: same bare name, as in 1.1.
            calls.append(x)
            return x * 2

        with Checkpoint(path) as cp:
            assert tmap(double, [1, 2], checkpoint=cp) == (2, 4)
        assert calls == [2]  # Input 1 came from the old row, which carries no origin.
        with Checkpoint(path) as cp:
            assert tmap(double, [1, 2], checkpoint=cp) == (2, 4)
        assert calls == [2]
