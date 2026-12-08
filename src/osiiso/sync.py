"""Shared engine for the thread- and process-backed queues.

:class:`_SyncQueue` implements the whole control plane — submission,
scheduling, retries, rate limiting, cancellation, timeouts, and shutdown —
on top of worker threads.  Concrete queues only define how one attempt of
one task is executed (:meth:`_SyncQueue._execute`) and how to interrupt it.
"""

from __future__ import annotations

import heapq
import queue as queue_mod
import threading
import time
from collections.abc import Callable
from typing import Any, Self

from .core import (
    FailPolicy,
    QueueMode,
    TimeoutPolicy,
    _auto_limit,
    _check_run_args,
    _describe,
    _emit,
    _QueueBase,
    _stop_task,
    _Task,
    logger,
)
from .exceptions import ClosedError, QueueFullError
from .group import SyncTaskGroup
from .handle import _SLICE, SyncTaskHandle, _wait_event, _wait_for
from .options import TaskOptions
from .result import RunSummary, TaskResult, make_result


class _Cancelled(Exception):
    """Internal cooperative cancellation signal."""


class _Ctl:
    """Per-active-task control block used to interrupt a running attempt."""

    __slots__ = ("cancel_ev", "wake", "slot")

    def __init__(self) -> None:
        """Create an unset control block; *wake* and *slot* are filled in by the executor."""
        self.cancel_ev = threading.Event()
        self.wake: threading.Event | None = None
        self.slot: Any = None

    def interrupt(self) -> None:
        """Flag cancellation and break the attempt out of whatever it is blocked on.

        Wakes a waiting thread executor and terminates a busy pool subprocess.
        """
        self.cancel_ev.set()
        wake = self.wake
        if wake is not None:
            wake.set()
        target = self.slot
        if target is not None:
            slot, attempt = target
            slot.terminate(attempt)


class _SyncQueue(_QueueBase[SyncTaskHandle, SyncTaskGroup]):
    """Thread-coordinated task queue base (see :class:`ThreadQueue` / :class:`ProcessQueue`)."""

    _group_cls = SyncTaskGroup
    _handle_cls = SyncTaskHandle
    #: ``(workers per CPU, minimum)`` for the auto-scaling limit.
    _auto_scale = (4, 4)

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
        initializer: Callable[..., Any] | None = None,
        initargs: tuple[Any, ...] = (),
        on_start: Callable[[SyncTaskHandle], Any] | None = None,
        on_complete: Callable[[TaskResult], Any] | None = None,
        on_retry: Callable[[SyncTaskHandle, BaseException], Any] | None = None,
    ) -> None:
        """Configure the queue; see :class:`ThreadQueue` / :class:`ProcessQueue` for what each argument means."""
        super().__init__(
            workers=workers,
            size=size,
            timeout=timeout,
            mode=mode,
            fail_policy=fail_policy,
            on_timeout=on_timeout,
            rate=rate,
            burst=burst,
            auto_limit=_auto_limit(*self._auto_scale),
            on_start=on_start,
            on_complete=on_complete,
            on_retry=on_retry,
        )
        self._ready: queue_mod.PriorityQueue[_Task] = queue_mod.PriorityQueue()
        self._initializer = initializer
        self._initargs = initargs
        self._lock = threading.RLock()
        self._done_cond = threading.Condition(self._lock)
        self._timer_cond = threading.Condition(self._lock)
        self._workers_cond = threading.Condition(self._lock)
        self._stoppers: set[threading.Thread] = set()  # Threads currently inside _stop_workers.
        self._threads: dict[int, threading.Thread] = {}
        self._active: dict[str, tuple[_Ctl, _Task]] = {}
        self._later: list[tuple[float, int, _Task]] = []
        self._timed: set[str] = set()
        self._timer_thread: threading.Thread | None = None
        self._shutdown_ev = threading.Event()
        self._publishing = 0
        self._local = threading.local()

    @property
    def active_count(self) -> int:
        """Tasks currently executing."""
        with self._lock:
            return len(self._active)

    @property
    def pending_count(self) -> int:
        """Tasks waiting to execute (queued or scheduled)."""
        with self._lock:
            return max(0, self._outstanding - len(self._active))

    @property
    def stats(self) -> dict[str, int | bool]:
        """Snapshot of queue metrics: pending/active/scheduled/completed/workers/closed."""
        with self._lock:
            return {
                "pending": max(0, self._outstanding - len(self._active)),
                "active": len(self._active),
                "scheduled": len(self._timed),
                "completed": len(self._results),
                "workers": len(self._threads),
                "closed": self._closed,
            }

    def start(self) -> Self:
        """Spawn workers and accept a new run.

        Called automatically by :meth:`run` and ``__enter__``.

        Returns:
            The queue itself, so ``q = ThreadQueue().start()`` reads naturally.

        Raises:
            ~osiiso.ClosedError: If the queue has been shut down.
        """
        with self._lock:
            if not self._inside():
                # A stop still in flight would take down the very workers this call is about to rely on: let it finish.
                while self._stopping and not self._closed:
                    self._workers_cond.wait(_SLICE)
            if self._closed:
                raise ClosedError("queue has been shut down")
            self._halt = False
            self._timed_out = False
            self._started = True
        self._spawn_workers()
        return self

    def join(self) -> None:
        """Block until every outstanding task has finished (starts the queue if needed).

        Raises:
            RuntimeError: If called from one of the queue's own tasks, hooks, or callbacks, which it would wait for forever.
        """
        self._refuse_inside("join()")
        if not self._started:
            self.start()
        self._await_idle(None)

    def run(self, timeout: float | None = None, *, strict: bool = False, fail_policy: FailPolicy | None = None) -> RunSummary:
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
            RuntimeError: If ``run()`` is already in progress, or is called from
                one of the queue's own tasks, hooks, or callbacks.
            ~osiiso.ExecutionError: If *strict* and any task failed.
        """
        _check_run_args(timeout, fail_policy)
        self._refuse_inside("run()")
        with self._lock:
            if self._running:
                raise RuntimeError("run() is already in progress")
            self._running = True
        run_start = time.perf_counter()
        saved_fp = self._fail_policy
        if fail_policy is not None:
            self._fail_policy = fail_policy
        effective = timeout if timeout is not None else self._timeout
        try:
            self.start()
            if self._mode == "finite":
                finished = self._await_idle(effective)
            else:
                finished = _wait_event(self._shutdown_ev, effective)
            if not finished:
                self._timed_out = True
                self._abort(kill=self._on_timeout == "cancel")
                self._await_idle(None)
            if self._mode == "finite" or self._timed_out:
                self._stop_workers()
        finally:
            with self._lock:
                window = [r for r in self._results[self._mark :] if not r.detached]
                self._mark = len(self._results)
                timed_out = self._timed_out
                self._timed_out = False
                self._halt = False
                self._running = False
                self._fail_policy = saved_fp
            summary = RunSummary.from_results(window, run_start=run_start, timed_out=timed_out)

        if strict:
            summary.raise_for_errors()
        return summary

    def shutdown(self, *, force: bool = False) -> None:
        """Stop the queue.

        Args:
            force: ``True`` cancels everything (including ``must_complete``
                tasks) immediately; ``False`` (default) finishes all
                outstanding work first.

        Raises:
            RuntimeError: If a graceful shutdown is requested from one of the
                queue's own tasks, hooks, or callbacks, which it would wait for
                forever.  From inside use :meth:`cancel` or ``shutdown(force=True)``.
        """
        with self._lock:
            closed = self._closed
        if closed:
            self._shutdown_ev.set()
            self._settle()
            return
        if not force:
            self._refuse_inside("shutdown()")
        with self._lock:
            self._shutting_down += 1  # reset() must not reopen the queue under this call.
        try:
            if force:
                with self._lock:
                    self._accepting = False
                self._abort(kill=True)
            else:
                with self._lock:
                    need_start = self._outstanding > 0 and not self._started
                if need_start:
                    self.start()
                with self._lock:
                    self._accepting = False
                self._await_idle(None)
                with self._lock:
                    self._halt = True
            self._stop_workers()
            with self._lock:
                self._closed = True
                self._timer_cond.notify_all()
                self._done_cond.notify_all()
        finally:
            with self._lock:
                self._shutting_down -= 1
        self._shutdown_ev.set()

    def __enter__(self) -> Self:
        """Start the queue and return it."""
        return self.start()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Drain outstanding work on a clean exit, or force-cancel it if the block raised."""
        self.shutdown(force=exc_type is not None)

    def cancel(self) -> threading.Thread | None:
        """Force-shutdown the queue; safe to call from inside a task.

        Returns the background shutdown thread when called from one of the
        queue's own threads, ``None`` otherwise.
        """
        if self._inside():
            t = threading.Thread(target=self.shutdown, kwargs={"force": True}, daemon=True)
            t.start()
            return t
        self.shutdown(force=True)
        return None

    def reset(self) -> None:
        """Restore a finished or shut-down queue for reuse.

        Cancels anything still pending and clears accumulated results.

        Raises:
            RuntimeError: If called during ``run()`` or ``shutdown()``, while
                workers are alive, or from one of the queue's own tasks, hooks,
                or callbacks.
        """
        self._refuse_inside("reset()")
        self._settle()
        with self._lock:
            if self._running:
                raise RuntimeError("cannot reset during run()")
            if self._shutting_down:
                raise RuntimeError("cannot reset while shutdown() is in progress")
            if self._threads:
                raise RuntimeError("cannot reset while workers are running — call shutdown() first")
        self._abort(kill=True)
        self._await_idle(None)
        self._purge_ready()
        with self._lock:
            self._results.clear()
            self._later.clear()
            self._timed.clear()
            self._shutdown_ev = threading.Event()
            self._publishing = 0
            self._reset_state()
            self._done_cond.notify_all()

    def _inside(self) -> bool:
        """``True`` on one of this queue's worker or execution threads."""
        return getattr(self._local, "inside", False)

    def _refuse_inside(self, what: str) -> None:
        """Refuse a call that would wait for the very task, hook, or callback making it.

        Raises:
            RuntimeError: If called from one of this queue's own threads, or
                from a thread that is publishing one of its results right now.
        """
        publishing: int = getattr(self._local, "publishing", 0)
        if self._inside() or publishing > 0:
            raise RuntimeError(
                f"{what} was called from one of the queue's own tasks, hooks, or callbacks and would wait for it forever; "
                "to stop the queue from inside use cancel() or shutdown(force=True)"
            )

    def _room(self) -> int | None:
        """Free slots for a batch fed from one of the queue's own threads, which cannot block for capacity.

        Any other caller blocks instead, so it gets ``None``.
        """
        if self._size and self._inside():
            with self._lock:
                return max(0, self._size - self._outstanding)
        return None

    def _worker_ctx(self, wid: int) -> Any:
        """Create per-worker state (an execution thread, a process slot); a failure aborts the queue.

        Args:
            wid: The worker's id, for naming whatever the context spawns.

        Returns:
            The context object handed to every :meth:`_execute` call on this worker.

        Raises:
            NotImplementedError: Always; each backend must override this.
        """
        raise NotImplementedError

    def _close_worker_ctx(self, wctx: Any) -> None:
        """Release per-worker state when the worker exits."""

    def _execute(self, t: _Task, ctl: _Ctl, wctx: Any) -> Any:
        """Run one attempt of one task (subclass hook).

        Args:
            t: The task to execute.
            ctl: Control block to watch for cancellation and register interrupt targets on.
            wctx: This worker's context from :meth:`_worker_ctx`.

        Returns:
            The task's return value.

        Raises:
            _Cancelled: If cancellation was requested.
            TimeoutError: If ``opts.timeout`` elapsed.
            Exception: Whatever the task itself raised.
        """
        raise NotImplementedError

    def _push(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> SyncTaskHandle:
        """Admit one task, then either schedule it for later or make it ready to run.

        On a bounded queue this blocks until the backlog drops below ``size``.

        Returns:
            The handle for the new task.

        Raises:
            ~osiiso.ClosedError: If the queue is not accepting tasks.
            ~osiiso.QueueFullError: If a full bounded queue is fed from one of its own threads.
        """
        with self._lock:
            self._check_accepting()
            if self._size:
                while self._outstanding >= self._size:
                    if self._inside():
                        raise QueueFullError("bounded queue is full; a queue task or hook cannot block on its own queue")
                    self._done_cond.wait(_SLICE)
                    self._check_accepting()
            t = self._new_task(fn, args, opts)
            tid = t.handle.task_id
            self._outstanding += 1
            self._waiting[tid] = t
            due = t.handle.scheduled_for
            if due is not None and due > time.perf_counter():
                heapq.heappush(self._later, (due, t.seq, t))
                self._timed.add(tid)
                self._ensure_timer()
                self._timer_cond.notify()
            else:
                self._ready.put(t)
        self._spawn_workers()
        return t.handle

    def _ensure_timer(self) -> None:
        """Start the scheduling thread if it is not already alive (lock held)."""
        th = self._timer_thread
        if th is None or not th.is_alive():
            self._timer_thread = threading.Thread(target=self._timer_loop, name="osiiso-timer", daemon=True)
            self._timer_thread.start()

    def _timer_loop(self) -> None:
        """Scheduling thread: move delayed tasks onto the ready queue as they come due.

        Entries for tasks withdrawn in the meantime are no longer in ``_timed``
        and are dropped when they surface.
        """
        with self._timer_cond:
            while not self._closed:
                if not self._later:
                    self._timer_cond.wait()
                    continue
                due, _, t = self._later[0]
                now = time.perf_counter()
                if due > now:
                    self._timer_cond.wait(due - now)
                    continue
                heapq.heappop(self._later)
                tid = t.handle.task_id
                if tid in self._timed:
                    self._timed.discard(tid)
                    self._ready.put(t)
                    self._spawn_workers()

    def _drop_stale_later(self) -> None:
        """Rebuild the scheduled heap once withdrawn entries outnumber live ones (lock held).

        Cancelling a scheduled task leaves its heap entry behind until it comes
        due; without this, cancelling many far-future tasks would keep them all.
        """
        if len(self._later) > 64 and len(self._later) > 2 * len(self._timed):
            self._later = [entry for entry in self._later if entry[2].handle.task_id in self._timed]
            heapq.heapify(self._later)

    def _backlog(self) -> int:
        """Tasks that are queued ready or running (scheduled ones excluded); lock held."""
        return len(self._waiting) - len(self._timed) + len(self._active)

    def _spawn_workers(self) -> None:
        """Create worker threads until the target count is reached.

        Spawning stays allowed while halted, so ``must_complete`` work released
        after an abort (for example by the timer) still finds a worker.
        """
        to_start: list[tuple[int, threading.Thread]] = []
        with self._lock:
            if self._closed or not self._started:
                return
            target = self._target_workers()
            while len(self._threads) < target:
                wid = next(self._wids)
                th = threading.Thread(target=self._worker, args=(wid,), name=f"osiiso-worker-{wid}", daemon=True)
                self._threads[wid] = th
                to_start.append((wid, th))
        started = 0
        try:
            for _, th in to_start:
                th.start()
                started += 1
        finally:
            if started < len(to_start):
                # The interpreter refused a thread: forget the ones that never ran, or a stop would wait for them.
                with self._lock:
                    for wid, th in to_start[started:]:
                        if self._threads.get(wid) is th:
                            del self._threads[wid]
                    self._workers_cond.notify_all()

    def _worker(self, wid: int) -> None:
        """Pull ready tasks and run them until the queue stops.

        A stop sentinel ends the worker only while the queue is stopping or
        stopped; one left over from an earlier stop is ignored.  A failing
        :meth:`_worker_ctx` aborts the whole queue.

        Args:
            wid: Worker id used for the thread name and the worker registry.
        """
        self._local.inside = True
        try:
            wctx = self._worker_ctx(wid)
        except BaseException:
            logger.exception("worker initializer failed; aborting queue")
            self._forget_worker(wid)
            self._abort(kill=True)
            return
        try:
            while True:
                t = self._ready.get()
                if t.fn is None:
                    with self._lock:
                        self._stops = max(0, self._stops - 1)
                        if self._stopping or not self._started:
                            return
                    continue
                ctl = self._claim(t)
                if ctl is not None:
                    self._attempts(t, ctl, wctx)
        finally:
            self._close_worker_ctx(wctx)
            self._forget_worker(wid)

    def _forget_worker(self, wid: int) -> None:
        """Deregister the calling worker and wake whoever is waiting for the workers to stop."""
        with self._lock:
            if self._threads.get(wid) is threading.current_thread():
                del self._threads[wid]
            self._workers_cond.notify_all()

    def _claim(self, t: _Task) -> _Ctl | None:
        """Take ownership of a dequeued task and register it as active.

        Returns:
            The task's control block, or ``None`` if the task was withdrawn
            while queued (or is cancelled here because the queue is halting).
        """
        h = t.handle
        with self._lock:
            if self._waiting.pop(h.task_id, None) is None:
                return None
            if not self._halt or t.opts.must_complete:
                ctl = _Ctl()
                self._active[h.task_id] = (ctl, t)
                return ctl
        self._record(h, make_result(h, "cancelled", message="cancelled during shutdown"))
        return None

    def _attempts(self, t: _Task, ctl: _Ctl, wctx: Any) -> None:
        """Run one claimed task to a final result, applying rate limiting, timeout, and retries.

        Always records a result — succeeded, failed, or cancelled — and
        unregisters the task from the active set.

        Args:
            t: The task to run.
            ctl: The control block registered for it by :meth:`_claim`.
            wctx: This worker's context from :meth:`_worker_ctx`.
        """
        h, o = t.handle, t.opts
        delay = o.retry_delay
        try:
            while True:
                if ctl.cancel_ev.is_set():
                    raise _Cancelled
                if self._gate is not None:
                    pause = self._gate.reserve()
                    if pause > 0 and ctl.cancel_ev.wait(pause):
                        raise _Cancelled
                h._mark_running()
                _emit(self._on_start, h)
                try:
                    value = self._execute(t, ctl, wctx)
                except _Cancelled:
                    raise
                except BaseException as exc:
                    retriable = (
                        isinstance(exc, Exception)
                        and not ctl.cancel_ev.is_set()
                        and h.attempts <= o.retries
                        and not (self._halt and not o.must_complete)
                    )
                    if retriable:
                        h._mark_retrying()
                        _emit(self._on_retry, h, exc)
                        if delay > 0:
                            if ctl.cancel_ev.wait(delay):
                                raise _Cancelled from None
                            delay *= o.backoff
                        continue
                    self._record(h, make_result(h, "failed", exception=exc, message=_describe(exc)))
                    return
                self._record(h, make_result(h, "succeeded", value=value))
                return
        except _Cancelled:
            self._record(h, make_result(h, "cancelled", message="cancelled"))
        except BaseException as exc:
            # Every outcome is recorded above; whatever escapes must not take the worker along or leave the task unresolved.
            logger.exception("task %s failed outside its own error handling", h.name)
            self._record(h, make_result(h, "failed", exception=exc, message=_describe(exc)))
        finally:
            with self._lock:
                self._active.pop(h.task_id, None)

    def _record(self, h: SyncTaskHandle, result: TaskResult) -> None:
        """Publish a task's final result: store it, wake waiters, apply ``fail_first``, fire ``on_complete``.

        Ignores repeat calls for a task that already finished.
        """
        callbacks = h._store_result(result)
        if callbacks is None:
            return
        with self._lock:
            self._publishing += 1
            self._results.append(result)
            self._outstanding -= 1
            fail_abort = result.status == "failed" and self._fail_policy == "fail_first" and not self._halt
            if fail_abort:
                self._halt = True
        local = self._local
        local.publishing = getattr(local, "publishing", 0) + 1  # Lets a blocking call from a callback be refused.
        try:
            if fail_abort:
                self._abort_tasks(kill=False)
            h._invoke_callbacks(callbacks)
            _emit(self._on_complete, result)
        finally:
            local.publishing -= 1
            with self._lock:
                self._publishing -= 1
                # Wake idle waiters once nothing is left, and blocked submitters whenever capacity frees.
                if self._size or (self._outstanding == 0 and self._publishing == 0):
                    self._done_cond.notify_all()

    def _await_idle(self, timeout: float | None) -> bool:
        """Block until nothing is outstanding.

        Args:
            timeout: Seconds to wait, or ``None`` for no limit.

        Returns:
            ``True`` if the queue went idle, ``False`` if *timeout* elapsed first.
        """
        with self._done_cond:
            return _wait_for(self._done_cond, lambda: self._outstanding == 0 and self._publishing == 0, timeout)

    def _cancel_task(self, task_id: str) -> bool:
        """Cancel one task: interrupt it if active, or withdraw it if it has not started.

        Returns:
            ``True`` if the task was found and cancelled.
        """
        with self._lock:
            entry = self._active.get(task_id)
            t = None if entry is not None else self._waiting.pop(task_id, None)
            if task_id in self._timed:
                self._timed.discard(task_id)
                self._drop_stale_later()
        if entry is not None:
            entry[0].interrupt()  # Outside the lock: terminating a subprocess can block.
            return True
        if t is None:
            return False
        self._record(t.handle, make_result(t.handle, "cancelled", message="cancelled before execution"))
        return True

    def _abort(self, *, kill: bool) -> None:
        """Halt the queue and cancel its tasks.

        Args:
            kill: Also cancel ``must_complete`` tasks, which are otherwise spared.
        """
        with self._lock:
            self._halt = True
        self._abort_tasks(kill=kill)

    def _abort_tasks(self, *, kill: bool) -> None:
        """Withdraw waiting tasks and interrupt active ones, without touching the halt flag.

        Args:
            kill: Also cancel ``must_complete`` tasks, which are otherwise spared.
        """
        with self._lock:
            dropped = [t for t in self._waiting.values() if kill or not t.opts.must_complete]
            for t in dropped:
                tid = t.handle.task_id
                del self._waiting[tid]
                self._timed.discard(tid)
            self._drop_stale_later()
            ctls = [ctl for ctl, t in self._active.values() if kill or not t.opts.must_complete]
        for t in dropped:
            self._record(t.handle, make_result(t.handle, "cancelled", message="cancelled before execution"))
        for ctl in ctls:
            ctl.interrupt()

    def _stop_workers(self) -> None:
        """Stop every worker and wait until none but the calling thread is left.

        Spawning is switched off first, so a task submitted while the workers
        wind down waits for the next :meth:`start` instead of bringing up a
        worker this call would lose track of.  Workers deregister themselves as
        they exit, and sentinels are topped up on every pass rather than issued
        once, so the wait still ends if a worker started by a concurrent
        :meth:`start` takes one meant for another.

        A worker thread may stop its own queue (``shutdown(force=True)`` from a
        hook or callback): it is never waited for, and it finds a sentinel of
        its own once the hook returns.
        """
        current = threading.current_thread()
        seen: set[threading.Thread] = set()
        with self._lock:
            self._started = False
            self._stopping += 1
            self._stoppers.add(current)
            self._workers_cond.notify_all()  # A worker that is stopping the queue too must not go on waiting for this one.
        try:
            with self._lock:
                while True:
                    # Workers that are stopping the queue themselves are busy in their hooks: never wait for those.
                    others = [w for w in self._threads.values() if w not in self._stoppers]
                    for _ in range(len(self._threads) - self._stops):
                        self._ready.put(_stop_task(next(self._counter)))
                        self._stops += 1
                    if not others:
                        break
                    seen.update(others)
                    self._workers_cond.wait(_SLICE)
            for w in seen:
                w.join()  # Each has deregistered already, so this only waits for the thread to unwind.
        finally:
            with self._lock:
                self._stoppers.discard(current)
                self._stopping = max(0, self._stopping - 1)  # reset() may have zeroed it while this call was waiting.
                if not self._stopping:
                    self._purge_ready()
                    # A worker that stopped the queue from a hook is still registered: it needs a sentinel to leave by.
                    for _ in range(len(self._threads) - self._stops):
                        self._ready.put(_stop_task(next(self._counter)))
                        self._stops += 1
                self._workers_cond.notify_all()  # start() waits for a stop in flight to finish.

    def _settle(self) -> None:
        """Wait for workers that are already on their way out (never from one of the queue's own threads).

        A worker that stopped the queue from a hook is still unwinding when the
        hook's ``shutdown()`` has done its work; ``reset()`` and a repeated
        ``shutdown()`` wait for it here instead of tripping over it.
        """
        if self._inside():
            return
        with self._lock:
            while self._threads and not self._started:
                self._workers_cond.wait(_SLICE)

    def _purge_ready(self) -> None:
        """Drop leftover stop sentinels and withdrawn tasks, so the ready queue holds live work only."""
        with self._lock:
            kept: list[_Task] = []
            while True:
                try:
                    t = self._ready.get_nowait()
                except queue_mod.Empty:
                    break
                if t.fn is not None and t.handle.task_id in self._waiting:
                    kept.append(t)
            for t in kept:
                self._ready.put(t)
            self._stops = 0
            self._workers_cond.notify_all()  # A stop still in flight must top its sentinels up again.
