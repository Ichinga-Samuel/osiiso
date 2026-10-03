"""AsyncQueue — asyncio-native task queue with priorities, retries, scheduling, and rate limiting.

Worker coroutines pull from a priority queue; each submission returns a
:class:`~osiiso.TaskHandle` and each ``run()`` a :class:`~osiiso.RunSummary`.
Delayed tasks are armed on loop timers, so they never occupy a worker before
they are due.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable
from inspect import isawaitable, iscoroutine
from typing import Any, Self

from .core import (
    FailPolicy,
    QueueMode,
    TimeoutPolicy,
    _auto_limit,
    _check_run_args,
    _emit,
    _is_async_callable,
    _QueueBase,
    _stop_task,
    _Task,
)
from .exceptions import ClosedError, QueueFullError
from .group import TaskGroup
from .handle import TaskHandle
from .options import TaskOptions
from .result import RunSummary, TaskResult, make_result


class AsyncQueue(_QueueBase[TaskHandle, TaskGroup]):
    """Asyncio task queue with priorities, retries, and graceful shutdown.

    Use as an async context manager: on ``__aexit__`` the queue drains
    remaining tasks before stopping workers, or cancels everything if the
    block raised.

    Args:
        workers: Fixed number of worker coroutines.  ``None`` (default) scales
            with the backlog up to ``min(32, cpu_count * 4)``.
        size: Maximum outstanding (queued + scheduled + running) tasks.
            ``0`` = unbounded.  When full, ``submit`` raises
            :class:`~osiiso.QueueFullError`, and a ``map()`` / ``group()``
            that does not fit whole is refused without submitting anything.
        timeout: Default per-run time limit in seconds for :meth:`run`.
        mode: ``"finite"`` (default) — ``run()`` returns once all tasks finish;
            ``"infinite"`` — ``run()`` blocks until :meth:`shutdown`.
        fail_policy: ``"continue"`` (default) collects all failures;
            ``"fail_first"`` aborts remaining tasks after the first failure
            (``must_complete`` tasks are spared).
        on_timeout: When a run times out — ``"complete"`` (default) lets
            ``must_complete`` tasks finish; ``"cancel"`` stops everything.
        rate: Maximum task attempts per second across all workers (``None`` = unlimited).
        burst: With *rate*, how many attempts may start back-to-back after idle.
        on_start: ``fn(handle)`` called as each attempt begins.
        on_complete: ``fn(result)`` called as each task finishes.
        on_retry: ``fn(handle, exception)`` called before each retry.

    Example::

        async with AsyncQueue(workers=4, rate=10) as q:
            q.map(fetch, urls, retries=3)
            summary = await q.run()
            print(summary.values)

    Note:
        The queue is bound to a single event loop; ``submit()`` must be called
        from the loop's thread (use :class:`~osiiso.SharedQueue` to submit
        from other threads).  ``handle.cancel()`` and ``queue.cancel()``
        are safe from any thread.

        A plain (sync) callable runs on the event loop's **default executor**
        via :func:`asyncio.to_thread`, which the rest of the application
        shares; a per-task timeout abandons that thread rather than stopping
        it.  Results accumulate across runs: a long-lived ``mode="infinite"``
        queue should call :meth:`clear_results` periodically.
    """

    _group_cls = TaskGroup
    _handle_cls = TaskHandle

    def __init__(
        self,
        *,
        workers: int | None = None,
        size: int = 0,
        timeout: float | None = None,
        mode: QueueMode = "finite",
        fail_policy: FailPolicy = "continue",
        on_timeout: TimeoutPolicy = "complete",
        rate: float | None = None,
        burst: int = 1,
        on_start: Callable[[TaskHandle], Any] | None = None,
        on_complete: Callable[[TaskResult], Any] | None = None,
        on_retry: Callable[[TaskHandle, BaseException], Any] | None = None,
    ) -> None:
        """Configure the queue; see the class docstring for what each argument means."""
        super().__init__(
            workers=workers,
            size=size,
            timeout=timeout,
            mode=mode,
            fail_policy=fail_policy,
            on_timeout=on_timeout,
            rate=rate,
            burst=burst,
            auto_limit=_auto_limit(4, 4),
            on_start=on_start,
            on_complete=on_complete,
            on_retry=on_retry,
        )
        self._worker_tasks: dict[int, asyncio.Task[None]] = {}
        self._runners: dict[str, tuple[asyncio.Task[None], _Task]] = {}
        self._timers: dict[str, asyncio.TimerHandle] = {}
        self._dormant: dict[str, _Task] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_tid: int | None = None
        self._bind_lock = threading.Lock()
        self._new_primitives()

    def _new_primitives(self) -> None:
        """Create the loop-bound queue and events (again after :meth:`reset`, possibly for a new loop)."""
        self._ready: asyncio.PriorityQueue[_Task] = asyncio.PriorityQueue()
        self._idle = asyncio.Event()
        self._idle.set()
        self._wake = asyncio.Event()

    @property
    def active_count(self) -> int:
        """Tasks currently executing."""
        return len(self._runners)

    @property
    def pending_count(self) -> int:
        """Tasks waiting to execute (queued or scheduled)."""
        return max(0, self._outstanding - len(self._runners))

    @property
    def stats(self) -> dict[str, int | bool]:
        """Snapshot of queue metrics: pending/active/scheduled/completed/workers/closed."""
        return {
            "pending": self.pending_count,
            "active": self.active_count,
            "scheduled": len(self._timers) + len(self._dormant),
            "completed": len(self._results),
            "workers": len(self._worker_tasks),
            "closed": self._closed,
        }

    async def start(self) -> Self:
        """Bind the running loop, arm pending timers, and spawn workers.

        Called automatically by :meth:`run` and ``__aenter__``.

        Returns:
            The queue itself, so ``q = await AsyncQueue().start()`` reads naturally.

        Raises:
            ~osiiso.ClosedError: If the queue has been shut down.
        """
        if self._closed:
            raise ClosedError("queue has been shut down")
        self._bind_loop()
        self._halt = False
        self._timed_out = False
        self._started = True
        dormant, self._dormant = self._dormant, {}
        for t in dormant.values():
            self._arm(t)
        self._spawn_workers()
        return self

    async def join(self) -> None:
        """Wait until every outstanding task has finished (starts the queue if needed)."""
        if not self._started:
            await self.start()
        await self._idle.wait()

    async def run(self, timeout: float | None = None, *, strict: bool = False, fail_policy: FailPolicy | None = None) -> RunSummary:
        """Execute all outstanding tasks and return a :class:`~osiiso.RunSummary`.

        Args:
            timeout: Time limit for this run (overrides the queue default).
            strict: Raise :class:`~osiiso.ExecutionError` if any task failed.
            fail_policy: Override the queue fail policy for this run only.

        Returns:
            A summary of the tasks completed during this run (detached tasks excluded).

        Raises:
            ValueError: If *timeout* or *fail_policy* is invalid.
            RuntimeError: If ``run()`` is already in progress.
            ~osiiso.ExecutionError: If *strict* and any task failed.
        """
        _check_run_args(timeout, fail_policy)
        if self._running:
            raise RuntimeError("run() is already in progress")
        self._running = True
        run_start = time.perf_counter()
        idx = len(self._results)
        saved_fp = self._fail_policy
        if fail_policy is not None:
            self._fail_policy = fail_policy
        effective = timeout if timeout is not None else self._timeout

        try:
            await self.start()
            waiter = self._idle.wait() if self._mode == "finite" else self._wake.wait()
            try:
                await asyncio.wait_for(waiter, effective)
            except TimeoutError:
                self._timed_out = True
                self._abort(kill=self._on_timeout == "cancel")
                await self._idle.wait()
            if self._mode == "finite" or self._timed_out:
                await self._stop_workers()
        finally:
            window = [r for r in self._results[idx:] if not r.detached]
            summary = RunSummary.from_results(window, run_start=run_start, timed_out=self._timed_out)
            self._timed_out = False
            self._halt = False
            self._running = False
            self._fail_policy = saved_fp

        if strict:
            summary.raise_for_errors()
        return summary

    async def shutdown(self, *, force: bool = False) -> None:
        """Stop the queue.

        Args:
            force: ``True`` cancels everything (including ``must_complete``
                tasks) immediately; ``False`` (default) finishes all
                outstanding work first.
        """
        if self._closed:
            self._wake.set()
            return
        if force:
            self._accepting = False
            self._abort(kill=True)
        else:
            if self._outstanding and not self._started:
                await self.start()
            self._accepting = False
            await self._idle.wait()
            self._halt = True
        await self._stop_workers()
        self._closed = True
        self._wake.set()

    async def __aenter__(self) -> Self:
        """Start the queue and return it."""
        return await self.start()

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Drain outstanding work on a clean exit, or force-cancel it if the block raised."""
        await self.shutdown(force=exc_type is not None)

    def cancel(self) -> Any:
        """Force-shutdown the queue from any thread.

        Returns the scheduled task/future when a loop is running, else ``None``.
        """
        loop = self._loop
        if loop is not None and loop.is_running():
            if threading.get_ident() == self._loop_tid:
                return loop.create_task(self.shutdown(force=True))
            return asyncio.run_coroutine_threadsafe(self.shutdown(force=True), loop)
        # Never started: cancel synchronously.
        self._accepting = False
        self._abort(kill=True)
        self._closed = True
        return None

    def reset(self) -> None:
        """Restore a finished or shut-down queue for reuse.

        Cancels anything still pending and clears accumulated results.

        Raises:
            RuntimeError: If called during ``run()`` or while workers are alive.
        """
        if self._running:
            raise RuntimeError("cannot reset during run()")
        if self._worker_tasks:
            raise RuntimeError("cannot reset while workers are running — call shutdown() first")
        self._abort(kill=True)
        self._results.clear()
        self._reset_state()
        self._new_primitives()
        self._loop = None
        self._loop_tid = None

    def _bind_loop(self) -> None:
        """Bind the queue to the running loop and remember its thread.

        Raises:
            RuntimeError: If another loop is already driving live workers or tasks.
        """
        loop = asyncio.get_running_loop()
        with self._bind_lock:
            if self._loop is not None and self._loop is not loop and (self._worker_tasks or self._runners or self._timers):
                raise RuntimeError("cannot switch event loops while running")
            self._loop = loop
            self._loop_tid = threading.get_ident()

    def _enqueue(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> TaskHandle:
        """Admit one task, then either arm its timer or make it ready to run.

        Returns:
            The handle for the new task.

        Raises:
            ~osiiso.ClosedError: If the queue is not accepting tasks.
            ~osiiso.QueueFullError: If a bounded queue is already full.
            ValueError: If a bare awaitable is submitted with arguments or retries (it can only be awaited once).
        """
        self._check_accepting()
        if self._size and self._outstanding >= self._size:
            raise QueueFullError(f"queue is full ({self._size} tasks outstanding)")
        if isawaitable(fn):
            if args:
                raise ValueError("positional arguments cannot be passed with a bare awaitable")
            if opts.retries:
                raise ValueError("a bare awaitable cannot be retried — submit a coroutine function instead")
        t = self._new_task(fn, args, opts)
        self._outstanding += 1
        self._idle.clear()
        self._waiting[t.handle.task_id] = t
        due = t.handle.scheduled_for
        if due is not None and due > time.perf_counter():
            self._arm(t)
        else:
            self._ready.put_nowait(t)
            self._spawn_workers()
        return t.handle

    def _arm(self, t: _Task) -> None:
        """Put a delayed task on a loop timer, parking it as dormant until the queue starts."""
        tid = t.handle.task_id
        if not self._started or self._loop is None:
            self._dormant[tid] = t
            return
        delay = max(0.0, (t.handle.scheduled_for or 0.0) - time.perf_counter())
        self._timers[tid] = self._loop.call_later(delay, self._release, t)

    def _release(self, t: _Task) -> None:
        """Timer callback: move a now-due task onto the ready queue."""
        self._timers.pop(t.handle.task_id, None)
        self._ready.put_nowait(t)
        self._spawn_workers()

    def _room(self) -> int | None:
        """Free slots on a bounded queue (a full one raises), or ``None`` when unbounded."""
        return self._size - self._outstanding if self._size else None

    def _backlog(self) -> int:
        """Tasks that are queued ready or running (scheduled ones excluded)."""
        return len(self._waiting) - len(self._timers) - len(self._dormant) + len(self._runners)

    def _spawn_workers(self) -> None:
        """Create worker coroutines until the target count is reached.

        Spawning stays allowed while halted, so ``must_complete`` work released
        after an abort (for example by a timer) still finds a worker.
        """
        if self._closed or not self._started or self._loop is None:
            return
        target = self._target_workers()
        while len(self._worker_tasks) < target:
            wid = next(self._wids)
            self._worker_tasks[wid] = self._loop.create_task(self._worker(wid), name=f"osiiso-worker-{wid}")

    async def _worker(self, wid: int) -> None:
        """Pull ready tasks and supervise each one's runner until a stop sentinel arrives.

        A popped task that is no longer in ``_waiting`` was cancelled while
        queued and is skipped.

        Args:
            wid: Worker id used for the asyncio task name and the worker registry.
        """
        try:
            while True:
                t = await self._ready.get()
                if t.fn is None:
                    return
                h = t.handle
                if self._waiting.pop(h.task_id, None) is None:
                    continue
                if self._halt and not t.opts.must_complete:
                    self._cancel_pending(t, message="cancelled during shutdown")
                    continue
                runner = asyncio.create_task(self._attempts(t), name=f"osiiso-task-{h.task_id[:8]}")
                self._runners[h.task_id] = (runner, t)
                try:
                    await runner
                except asyncio.CancelledError:
                    if not runner.cancelled():
                        # The worker itself was cancelled from outside.
                        runner.cancel()
                        raise
                finally:
                    self._runners.pop(h.task_id, None)
                    if not h.done():
                        # Cancelled before its first step, so _attempts never got to record it.
                        self._record(h, make_result(h, "cancelled", message="cancelled"))
        finally:
            self._worker_tasks.pop(wid, None)

    async def _attempts(self, t: _Task) -> None:
        """Run one task to a final result, applying rate limiting, timeout, and retries.

        Always records a result: succeeded, failed after the last attempt, or
        cancelled (in which case :class:`asyncio.CancelledError` is re-raised).
        """
        h, o = t.handle, t.opts
        delay = o.retry_delay
        try:
            while True:
                if self._gate is not None:
                    pause = self._gate.reserve()
                    if pause > 0:
                        await asyncio.sleep(pause)
                h._mark_running()
                _emit(self._on_start, h)
                try:
                    value = await asyncio.wait_for(self._call(t), o.timeout)
                except asyncio.CancelledError:
                    raise
                except BaseException as exc:
                    if isinstance(exc, Exception) and h.attempts <= o.retries and not (self._halt and not o.must_complete):
                        h._mark_retrying()
                        _emit(self._on_retry, h, exc)
                        if delay > 0:
                            await asyncio.sleep(delay)
                            delay *= o.backoff
                        continue
                    self._record(h, make_result(h, "failed", exception=exc, message=str(exc)))
                    return
                self._record(h, make_result(h, "succeeded", value=value))
                return
        except asyncio.CancelledError:
            self._record(h, make_result(h, "cancelled", message="cancelled"))
            raise

    @staticmethod
    async def _call(t: _Task) -> Any:
        """Perform one attempt: await an awaitable, await an async callable, or off-load a sync call to a thread.

        Returns:
            The task's return value, awaited if the sync call returned an awaitable.
        """
        fn = t.fn
        if isawaitable(fn):
            return await fn
        if _is_async_callable(fn):
            return await fn(*t.args)
        result = await asyncio.to_thread(fn, *t.args)
        if isawaitable(result):
            return await result
        return result

    def _record(self, h: TaskHandle, result: TaskResult) -> None:
        """Publish a task's final result: store it, update counters, apply ``fail_first``, fire ``on_complete``.

        Ignores repeat calls for a task that already finished.
        """
        callbacks = h._store_result(result)
        if callbacks is None:
            return
        self._results.append(result)
        self._outstanding -= 1
        if result.status == "failed" and self._fail_policy == "fail_first" and not self._halt:
            self._abort(kill=False)
        h._invoke_callbacks(callbacks)
        if self._outstanding <= 0:
            self._idle.set()
        _emit(self._on_complete, result)

    def _cancel_task(self, task_id: str) -> bool:
        """Cancel one task from any thread, hopping onto the loop thread when needed.

        Returns:
            ``True`` if the cancellation was accepted (or handed off to the loop).
        """
        loop = self._loop
        if loop is not None and loop.is_running() and threading.get_ident() != self._loop_tid:
            loop.call_soon_threadsafe(self._cancel_local, task_id)
            return True
        return self._cancel_local(task_id)

    def _cancel_local(self, task_id: str) -> bool:
        """Cancel a task on the loop thread: stop its runner, or withdraw it if it has not started.

        Returns:
            ``True`` if the task was found and cancelled.
        """
        entry = self._runners.get(task_id)
        if entry is not None:
            entry[0].cancel()
            return True
        t = self._waiting.get(task_id)
        if t is None:
            return False
        self._withdraw(t)
        return True

    def _withdraw(self, t: _Task) -> None:
        """Cancel a task that has not started, wherever it waits: timer, dormant, or ready queue."""
        tid = t.handle.task_id
        del self._waiting[tid]
        timer = self._timers.pop(tid, None)
        if timer is not None:
            timer.cancel()
        self._dormant.pop(tid, None)
        self._cancel_pending(t)

    def _abort(self, *, kill: bool) -> None:
        """Halt the queue and cancel waiting and running tasks.

        Args:
            kill: Also cancel ``must_complete`` tasks, which are otherwise spared.
        """
        self._halt = True
        for t in [t for t in self._waiting.values() if kill or not t.opts.must_complete]:
            self._withdraw(t)
        for runner, t in list(self._runners.values()):
            if kill or not t.opts.must_complete:
                runner.cancel()

    def _cancel_pending(self, t: _Task, *, message: str = "cancelled before execution") -> None:
        """Cancel a task that never started and release an owned bare awaitable."""
        fn = t.fn
        if iscoroutine(fn):
            fn.close()
        elif isawaitable(fn):
            cancel = getattr(fn, "cancel", None)
            close = getattr(fn, "close", None)
            if callable(cancel):
                cancel()
            elif callable(close):
                close()
        self._record(t.handle, make_result(t.handle, "cancelled", message=message))

    async def _stop_workers(self) -> None:
        """Send one stop sentinel per worker, wait for them all to exit, and clear the queue of leftovers."""
        if self._worker_tasks:
            workers = list(self._worker_tasks.values())
            for _ in workers:
                self._ready.put_nowait(_stop_task(next(self._counter)))
            await asyncio.gather(*workers, return_exceptions=True)
            self._worker_tasks.clear()
        self._purge_ready()
        self._started = False

    def _purge_ready(self) -> None:
        """Drop leftover stop sentinels and withdrawn tasks, so a restarted worker neither exits at once nor skips stale entries."""
        kept: list[_Task] = []
        while not self._ready.empty():
            t = self._ready.get_nowait()
            if t.fn is not None and t.handle.task_id in self._waiting:
                kept.append(t)
        for t in kept:
            self._ready.put_nowait(t)
