"""AsyncQueue — asyncio-native task queue with priorities, retries, scheduling, and rate limiting.

Worker coroutines pull from a priority queue; each submission returns a
:class:`~osiiso.TaskHandle` and each ``run()`` a :class:`~osiiso.RunSummary`.
Delayed tasks are armed on loop timers, so they never occupy a worker before
they are due.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import threading
import time
from collections.abc import Callable
from contextvars import copy_context
from functools import partial
from inspect import isawaitable, iscoroutine
from typing import Any, Self

from .core import (
    FailPolicy,
    QueueMode,
    TimeoutPolicy,
    _auto_limit,
    _check_run_args,
    _describe,
    _emit,
    _is_async_callable,
    _QueueBase,
    _stop_task,
    _Task,
    logger,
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
        self._run_id = 0  # Counts run() calls, so a run stranded on a closed loop can tell it is no longer current.
        self._saved_fp: FailPolicy = fail_policy  # The queue's own fail_policy, while a run() overrides it.
        self._bind_lock = threading.RLock()
        self._closer: asyncio.Task[None] | None = None
        self._new_primitives()

    def _new_primitives(self) -> None:
        """Create the loop-bound queue and events (again after :meth:`reset`, possibly for a new loop)."""
        self._ready: asyncio.PriorityQueue[_Task] = asyncio.PriorityQueue()
        self._idle = asyncio.Event()
        self._idle.set()
        self._wake = asyncio.Event()
        self._stops = 0  # The new ready queue holds no stop sentinels.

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
        """Wait until every outstanding task has finished (starts the queue if needed).

        Raises:
            RuntimeError: If called from one of the queue's own tasks, which it would wait for forever.
        """
        self._refuse_inside("join()")
        if not self._alive():
            await self.start()
        await self._until_idle()

    async def run(self, timeout: float | None = None, *, strict: bool = False, fail_policy: FailPolicy | None = None) -> RunSummary:
        """Execute all outstanding tasks and return a :class:`~osiiso.RunSummary`.

        Args:
            timeout: Time limit for this run (overrides the queue default).
            strict: Raise :class:`~osiiso.ExecutionError` if any task failed.
            fail_policy: Override the queue fail policy for this run only.

        Returns:
            A summary of every task that finished since the previous ``run()``
            returned — including any that finished before this call, on a queue
            that was already started (detached tasks excluded).

        Raises:
            ValueError: If *timeout* or *fail_policy* is invalid.
            RuntimeError: If ``run()`` is already in progress, or is called from one of the queue's own tasks.
            ~osiiso.ExecutionError: If *strict* and any task failed.
        """
        _check_run_args(timeout, fail_policy)
        self._refuse_inside("run()")
        self._leave_dead_loop()  # A run() stranded on a loop that was closed under it must not block this one.
        if self._running:
            raise RuntimeError("run() is already in progress")
        self._running = True
        self._run_id += 1
        run_id = self._run_id
        run_start = time.perf_counter()
        self._saved_fp = self._fail_policy
        if fail_policy is not None:
            self._fail_policy = fail_policy
        effective = timeout if timeout is not None else self._timeout

        try:
            await self.start()
            waiter = self._until_idle() if self._mode == "finite" else self._wake.wait()
            try:
                await asyncio.wait_for(waiter, effective)
            except TimeoutError:
                self._timed_out = True
                self._abort(kill=self._on_timeout == "cancel")
                await self._until_idle()
            if self._mode == "finite" or self._timed_out:
                await self._stop_workers()
        finally:
            if run_id == self._run_id and self._running:
                window = [r for r in self._results[self._mark :] if not r.detached]
                self._mark = len(self._results)
                timed_out = self._timed_out
                self._end_run()
            else:
                # This run was stranded on a loop closed under it, and is only now being cleaned up (by the garbage
                # collector, say): the queue has moved on, so it must not touch the state of whatever runs now.
                window, timed_out = [], False
            summary = RunSummary.from_results(window, run_start=run_start, timed_out=timed_out)

        if strict:
            summary.raise_for_errors()
        return summary

    def _end_run(self) -> None:
        """Clear the per-run state: the flags and the per-run ``fail_policy`` override."""
        self._timed_out = False
        self._halt = False
        self._running = False
        self._fail_policy = self._saved_fp

    async def shutdown(self, *, force: bool = False) -> None:
        """Stop the queue.

        Args:
            force: ``True`` cancels everything (including ``must_complete``
                tasks) immediately; ``False`` (default) finishes all
                outstanding work first.

        Raises:
            RuntimeError: If a graceful shutdown is requested from one of the
                queue's own tasks, which it would wait for forever.  From inside
                a task use :meth:`cancel` or ``shutdown(force=True)``.
        """
        self._leave_dead_loop()
        if self._closed:
            self._wake.set()
            return
        self._bind_loop()  # Refuses a loop other than the one the workers live on: waiting for them there would hang.
        if force and self._inside():
            self.cancel()  # The caller is one of the tasks being cancelled: let a task of its own finish the job.
            return
        if not force:
            self._refuse_inside("shutdown()")
        self._shutting_down += 1  # reset() must not reopen the queue under this call.
        try:
            if force:
                self._accepting = False
                self._abort(kill=True)
            else:
                if self._outstanding and not self._alive():
                    await self.start()
                self._accepting = False
                await self._until_idle()
                self._halt = True
            await self._stop_workers()
            self._closed = True
        finally:
            self._shutting_down = max(0, self._shutting_down - 1)  # Moving to a new loop may have zeroed it.
        self._wake.set()

    async def _until_idle(self) -> None:
        """Wait until nothing is outstanding.

        The event only says that the queue *went* idle: work admitted between
        that moment and this coroutine resuming has to be waited for as well.
        """
        while True:
            await self._idle.wait()
            if self._idle.is_set():
                return

    def _alive(self) -> bool:
        """``True`` if the queue is started on the event loop that is running now."""
        return self._started and self._loop is asyncio.get_running_loop()

    def _on_loop_thread(self) -> bool:
        """``True`` when called on the thread that is running the queue's event loop right now.

        Asking the loop, rather than remembering the thread that bound it, stays
        right when one loop object is later run from another thread.
        """
        try:
            return asyncio.get_running_loop() is self._loop
        except RuntimeError:
            return False

    def _inside(self) -> bool:
        """``True`` when called from one of this queue's own running tasks."""
        try:
            current = asyncio.current_task()
        except RuntimeError:
            return False
        return current is not None and any(runner is current for runner, _ in self._runners.values())

    def _refuse_inside(self, what: str) -> None:
        """Refuse a call that would wait for the very task making it.

        Raises:
            RuntimeError: If called from one of this queue's own running tasks.
        """
        if self._inside():
            raise RuntimeError(
                f"{what} was called from one of the queue's own tasks and would wait for that task forever; "
                "to stop the queue from inside a task use cancel() or shutdown(force=True)"
            )

    async def __aenter__(self) -> Self:
        """Start the queue and return it."""
        return await self.start()

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Drain outstanding work on a clean exit, or force-cancel it if the block raised."""
        await self.shutdown(force=exc_type is not None)

    def cancel(self) -> asyncio.Task[None] | concurrent.futures.Future[None] | None:
        """Force-shutdown the queue from any thread.

        Returns:
            The task doing the shutdown when called on the loop's thread, a
            :class:`concurrent.futures.Future` for it when called from another
            thread, or ``None`` if no loop is running (the queue is then
            cancelled before this returns).
        """
        self._leave_dead_loop()
        loop = self._loop
        if loop is not None and loop.is_running():
            if self._on_loop_thread():
                # The loop holds its tasks weakly; keep this one alive until it has shut the queue down.
                self._closer = loop.create_task(self.shutdown(force=True), name="osiiso-cancel")
                return self._closer
            return asyncio.run_coroutine_threadsafe(self.shutdown(force=True), loop)
        # No loop is running: cancel synchronously.
        self._accepting = False
        self._abort(kill=True)
        self._purge_ready()
        self._closed = True
        return None

    def reset(self) -> None:
        """Restore a finished or shut-down queue for reuse.

        Cancels anything still pending and clears accumulated results.

        Raises:
            RuntimeError: If called during ``run()`` or ``shutdown()``, or while workers are alive.
        """
        self._leave_dead_loop()
        if self._running:
            raise RuntimeError("cannot reset during run()")
        if self._shutting_down:
            raise RuntimeError("cannot reset while shutdown() is in progress")
        if self._worker_tasks:
            raise RuntimeError("cannot reset while workers are running — call shutdown() first")
        self._abort(kill=True)
        self._results.clear()
        self._reset_state()
        self._new_primitives()
        self._loop = None

    def _bind_loop(self) -> None:
        """Bind the queue to the running loop.

        A queue may move to another loop between runs (two ``asyncio.run()``
        calls on one queue, say): whatever is still pending moves with it.

        Raises:
            RuntimeError: If another loop that is still open is driving live workers, tasks, or a ``run()``.
        """
        loop = asyncio.get_running_loop()
        with self._bind_lock:
            old = self._loop
            if old is not None and old is not loop:
                if not old.is_closed() and (self._worker_tasks or self._runners or self._timers or self._running):
                    raise RuntimeError(
                        "cannot switch event loops while running: this queue is busy on another event loop that is "
                        "still open; await run(), join(), and shutdown() there, or call cancel(), which works from anywhere"
                    )
                self._rebind()
            self._loop = loop

    def _rebind(self) -> None:
        """Carry the queue's pending work over to a new event loop.

        asyncio's queue and events belong to the loop that first waited on
        them, so they are rebuilt: ready tasks are queued again and delayed
        ones parked until :meth:`start` re-arms them.  Anything stranded on a
        closed loop is let go: its workers can never run again, and a task that
        was executing there is recorded as cancelled.
        """
        self._loop = None  # Unbound from here on, so nothing run below (a done-callback, say) looks at the old loop again.
        if self._running:
            # A run() was suspended on the closed loop and can never resume there.
            self._run_id += 1
            self._end_run()
        self._shutting_down = 0  # Likewise any shutdown() that was suspended there.
        stranded = [t for _, t in self._runners.values()]
        self._runners.clear()
        self._worker_tasks.clear()
        for tid in self._timers:
            t = self._waiting.get(tid)
            if t is not None:
                self._dormant[tid] = t
        self._timers.clear()
        pending: list[_Task] = []
        while not self._ready.empty():
            t = self._ready.get_nowait()
            if t.fn is not None and t.handle.task_id in self._waiting:
                pending.append(t)
        self._new_primitives()
        for t in pending:
            self._ready.put_nowait(t)
        self._started = False
        for t in stranded:
            self._record(t.handle, make_result(t.handle, "cancelled", message="cancelled: its event loop was closed"))
        if self._outstanding > 0:
            self._idle.clear()

    def _leave_dead_loop(self) -> None:
        """Let go of an event loop that was closed with this queue's tasks still pending on it.

        ``asyncio.run()`` cancels what is left before it closes its loop; a loop
        closed by hand does not, and anything that touched the queue's old
        primitives would then try to wake futures on a closed loop.
        """
        loop = self._loop
        if loop is not None and loop.is_closed():
            with self._bind_lock:
                if self._loop is loop:
                    self._rebind()

    def _check_task(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> None:
        """Refuse what this queue cannot run: a non-callable, or a bare awaitable given arguments or retries.

        Raises:
            TypeError: If *fn* is neither callable nor awaitable.
            ValueError: If a bare awaitable is submitted with arguments or retries (it can only be awaited once).
        """
        if isawaitable(fn):
            if args:
                raise ValueError("positional arguments cannot be passed with a bare awaitable")
            if opts.retries:
                raise ValueError("a bare awaitable cannot be retried — submit a coroutine function instead")
        elif not callable(fn):
            raise TypeError(f"task must be a callable or an awaitable, not {type(fn).__name__}")

    def _push(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> TaskHandle:
        """Admit one task, then either arm its timer or make it ready to run.

        The task will run in a copy of the caller's :mod:`contextvars` context,
        as a task made by :func:`asyncio.create_task` would.

        Returns:
            The handle for the new task.

        Raises:
            ~osiiso.ClosedError: If the queue is not accepting tasks.
            ~osiiso.QueueFullError: If a bounded queue is already full.
            RuntimeError: If called from a thread other than the one running the queue's loop.
        """
        loop = self._loop
        if loop is not None:
            if loop.is_closed():
                self._leave_dead_loop()
            elif loop.is_running() and not self._on_loop_thread():
                raise RuntimeError(
                    "AsyncQueue is not thread-safe: submit from the thread running its event loop, "
                    "or use SharedQueue to submit from other threads"
                )
        self._check_accepting()
        if self._size and self._outstanding >= self._size:
            raise QueueFullError(f"queue is full ({self._size} tasks outstanding)")
        t = self._new_task(fn, args, opts)
        t.ctx = copy_context()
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
        loop = self._loop
        if not self._started or loop is None or loop.is_closed():
            self._dormant[tid] = t
            return
        delay = max(0.0, (t.handle.scheduled_for or 0.0) - time.perf_counter())
        self._timers[tid] = loop.call_later(delay, self._release, t)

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
        loop = self._loop
        if self._closed or not self._started or loop is None or loop.is_closed():
            return
        target = self._target_workers()
        while len(self._worker_tasks) < target:
            wid = next(self._wids)
            worker = loop.create_task(self._worker(wid), name=f"osiiso-worker-{wid}")
            self._worker_tasks[wid] = worker
            worker.add_done_callback(partial(self._worker_done, wid))

    async def _worker(self, wid: int) -> None:
        """Pull ready tasks and supervise each one's runner until the queue stops.

        A popped task that is no longer in ``_waiting`` was cancelled while
        queued and is skipped.  A stop sentinel ends the worker only while the
        queue is stopping or stopped; one left over from an earlier stop is
        ignored.

        Args:
            wid: Worker id used for the asyncio task name and the worker registry.
        """
        me = asyncio.current_task()
        assert me is not None
        try:
            while True:
                t = await self._ready.get()
                if t.fn is None:
                    self._stops = max(0, self._stops - 1)
                    if self._stopping or not self._started:
                        return
                    continue
                h = t.handle
                if self._waiting.pop(h.task_id, None) is None:
                    continue
                if self._halt and not t.opts.must_complete:
                    self._cancel_pending(t, message="cancelled during shutdown")
                    continue
                runner = asyncio.create_task(self._attempts(t), name=f"osiiso-task-{h.task_id[:8]}", context=t.ctx)
                self._runners[h.task_id] = (runner, t)
                try:
                    await runner
                except asyncio.CancelledError:
                    # Cancelling a task that awaits another passes the request on to it, so a cancelled
                    # runner alone cannot tell "this task was cancelled" from "this worker was".
                    if not runner.cancelled() or me.cancelling():
                        # The worker itself was cancelled: by loop teardown, or along with whoever was stopping it.
                        runner.cancel()
                        raise
                except BaseException as exc:
                    # _attempts records every outcome itself; whatever escapes it must not take the worker along.
                    logger.exception("task %s failed outside its own error handling", h.name)
                    self._record(h, make_result(h, "failed", exception=exc, message=_describe(exc)))
                finally:
                    self._runners.pop(h.task_id, None)
                    if not h.done():
                        # Cancelled before its first step, so _attempts never got to record it.
                        self._record(h, make_result(h, "cancelled", message="cancelled"))
                if me.cancelling():
                    # The task absorbed a cancellation that was aimed at this worker.
                    raise asyncio.CancelledError
        finally:
            if self._worker_tasks.get(wid) is me:
                del self._worker_tasks[wid]

    def _worker_done(self, wid: int, task: asyncio.Task[None]) -> None:
        """Done-callback for a worker: forget one that never ran, and report one that crashed.

        A worker that ran has already deregistered itself; one cancelled before
        its first step never reached that code.
        """
        if self._worker_tasks.get(wid) is task:
            del self._worker_tasks[wid]
        if not task.cancelled() and task.exception() is not None:
            logger.error("worker %s crashed", task.get_name(), exc_info=task.exception())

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
                    if o.timeout is None:
                        value = await self._call(t)
                    else:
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
                    self._record(h, make_result(h, "failed", exception=exc, message=_describe(exc)))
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
        _emit(self._on_complete, result)
        # Idle is signalled last, so work that a callback or the hook just submitted is waited for.
        if self._outstanding <= 0:
            self._idle.set()

    def _cancel_task(self, task_id: str) -> bool:
        """Cancel one task from any thread, hopping onto the loop thread when needed.

        Returns:
            ``True`` if the cancellation was accepted (or handed off to the loop).
        """
        self._leave_dead_loop()
        loop = self._loop
        if loop is not None and loop.is_running() and not self._on_loop_thread():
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
        self._unlink(t)
        self._cancel_pending(t)

    def _unlink(self, t: _Task) -> None:
        """Take a waiting task out of the books (no user code runs here)."""
        tid = t.handle.task_id
        del self._waiting[tid]
        timer = self._timers.pop(tid, None)
        if timer is not None:
            timer.cancel()
        self._dormant.pop(tid, None)

    def _abort(self, *, kill: bool) -> None:
        """Halt the queue and cancel waiting and running tasks.

        Every task is taken out of the books before the first cancellation is
        published: publishing runs done-callbacks and ``on_complete``, and user
        code that cancels another task must find the books consistent.

        Args:
            kill: Also cancel ``must_complete`` tasks, which are otherwise spared.
        """
        self._halt = True
        dropped = [t for t in self._waiting.values() if kill or not t.opts.must_complete]
        for t in dropped:
            self._unlink(t)
        for runner, t in list(self._runners.values()):
            if kill or not t.opts.must_complete:
                runner.cancel()
        for t in dropped:
            self._cancel_pending(t)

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
        """Stop every worker, wait until none is left, and clear the queue of leftovers.

        Spawning is switched off first, so a task submitted while the workers
        wind down waits for the next :meth:`start` instead of bringing up a
        worker this call would lose track of.  Sentinels are topped up on every
        pass rather than issued once, so the wait still ends if a worker
        started by a concurrent :meth:`start` takes one meant for another.
        """
        self._started = False
        self._stopping += 1
        try:
            while True:
                alive = [w for w in self._worker_tasks.values() if not w.done()]
                if not alive:
                    break
                for _ in range(len(alive) - self._stops):
                    self._ready.put_nowait(_stop_task(next(self._counter)))
                    self._stops += 1
                await asyncio.wait(alive, return_when=asyncio.FIRST_COMPLETED)
        finally:
            self._stopping = max(0, self._stopping - 1)  # reset() may have zeroed it while this call was suspended.
        self._worker_tasks.clear()  # Only finished workers can be left in it by now.
        self._purge_ready()
        self._started = False

    def _purge_ready(self) -> None:
        """Drop leftover stop sentinels and withdrawn tasks, so the ready queue holds live work only."""
        kept: list[_Task] = []
        while not self._ready.empty():
            t = self._ready.get_nowait()
            if t.fn is not None and t.handle.task_id in self._waiting:
                kept.append(t)
        for t in kept:
            self._ready.put_nowait(t)
        self._stops = 0
