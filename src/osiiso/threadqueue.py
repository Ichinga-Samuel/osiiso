"""ThreadQueue — thread-based task queue for blocking I/O-bound work."""

from __future__ import annotations

import queue as queue_mod
import threading
import time
from collections.abc import Callable
from inspect import isawaitable
from typing import Any

from .core import _is_async_callable, _Task, logger
from .options import TaskOptions
from .sync import _Cancelled, _Ctl, _SyncQueue

_Job = tuple[Callable[..., Any], tuple[Any, ...], list[tuple[str, Any]], threading.Event]


def _exec_main(
    jobs: queue_mod.SimpleQueue[_Job | None],
    ready: threading.Event,
    failure: list[BaseException],
    local: threading.local,
    initializer: Callable[..., Any] | None,
    initargs: tuple[Any, ...],
) -> None:
    """Body of an execution thread: run the initializer, then attempts from *jobs* until ``None`` arrives.

    Args:
        jobs: Attempts to run, each ``(fn, args, box, wake)``.
        ready: Set once the initializer has finished (or failed).
        failure: Receives the initializer's exception, if it raised.
        local: The queue's thread-local, flagged so reentrant submissions are detected.
        initializer: Callable run once before the first attempt.
        initargs: Positional arguments for *initializer*.
    """
    local.inside = True
    if initializer is not None:
        try:
            initializer(*initargs)
        except BaseException as exc:
            failure.append(exc)
            ready.set()
            return
    ready.set()
    for job in iter(jobs.get, None):
        _run_job(*job)
        del job  # Drop the finished attempt before blocking for the next one.


def _run_job(fn: Callable[..., Any], args: tuple[Any, ...], box: list[tuple[str, Any]], wake: threading.Event) -> None:
    """Run one attempt, box its value or exception, then wake the worker."""
    try:
        box.append(("v", fn(*args)))
    except BaseException as exc:
        box.append(("e", exc))
    wake.set()


class _Executor:
    """One worker's execution thread, reused across attempts.

    Reusing the thread saves a thread spawn per attempt and lets thread-local
    state set up by the initializer reach every task.  An attempt that is
    abandoned (timeout or cancellation) retires its thread — it finishes that
    attempt in the background, discards the outcome, and exits — and the next
    attempt starts a fresh one.
    """

    __slots__ = ("_name", "_local", "_init", "_initargs", "_jobs", "_thread")

    def __init__(self, name: str, local: threading.local, initializer: Callable[..., Any] | None, initargs: tuple[Any, ...]) -> None:
        """Start the first execution thread.

        Raises:
            BaseException: Whatever the initializer raised.
        """
        self._name = name
        self._local = local
        self._init = initializer
        self._initargs = initargs
        self._jobs: queue_mod.SimpleQueue[_Job | None] | None = None
        self._thread: threading.Thread | None = None
        self._spawn()

    def _spawn(self) -> tuple[queue_mod.SimpleQueue[_Job | None], threading.Thread]:
        """Start an execution thread and wait for its initializer.

        Returns:
            The new thread's job queue and the thread itself.

        Raises:
            BaseException: Whatever the initializer raised.
        """
        jobs: queue_mod.SimpleQueue[_Job | None] = queue_mod.SimpleQueue()
        ready = threading.Event()
        failure: list[BaseException] = []
        thread = threading.Thread(
            target=_exec_main, args=(jobs, ready, failure, self._local, self._init, self._initargs), name=self._name, daemon=True
        )
        thread.start()
        ready.wait()
        if failure:
            raise failure[0]
        self._jobs, self._thread = jobs, thread
        return jobs, thread

    def submit(self, job: _Job) -> threading.Thread:
        """Hand one attempt to the execution thread, starting a replacement first if the last one was retired.

        Returns:
            The thread running the attempt.

        Raises:
            BaseException: Whatever a replacement thread's initializer raised.
        """
        jobs, thread = self._jobs, self._thread
        if jobs is None or thread is None:
            jobs, thread = self._spawn()
        jobs.put(job)
        return thread

    def abandon(self) -> None:
        """Retire the current thread; it exits once its attempt (if any) returns."""
        if self._jobs is not None:
            self._jobs.put(None)
        self._jobs = self._thread = None

    def close(self) -> None:
        """Retire the current thread and wait for it, unless it was already abandoned mid-attempt."""
        thread = self._thread
        self.abandon()
        if thread is not None:
            thread.join()


class ThreadQueue(_SyncQueue):
    """Thread-based task queue with priorities, retries, and graceful shutdown.

    Use as a context manager: on ``__exit__`` the queue drains remaining
    tasks before stopping workers, or cancels everything if the block raised.

    Each worker runs its attempts on a dedicated execution thread that it
    supervises, so per-task timeouts and cancellation stay responsive even
    for code that never yields.  A cancelled or timed-out attempt is
    *abandoned* — its thread keeps running it to completion in the
    background, its outcome is discarded, and the worker continues on a
    fresh execution thread.  Python cannot stop a thread, so an abandoned
    callable that never returns keeps its thread for the life of the process.

    Args:
        workers: Fixed number of worker threads.  ``None`` (default) scales
            with the backlog up to ``min(32, cpu_count * 4)``.
        size: Maximum outstanding (queued + scheduled + running) tasks.
            ``0`` = unbounded.  When full, ``submit`` blocks until space frees.
        timeout: Default per-run time limit in seconds for :meth:`run`.
        mode: ``"finite"`` (default) — ``run()`` returns once all tasks finish;
            ``"infinite"`` — ``run()`` blocks until :meth:`shutdown`.
        fail_policy: ``"continue"`` (default) collects all failures;
            ``"fail_first"`` aborts remaining tasks after the first failure
            (``must_complete`` tasks are spared).
        on_timeout: When a run times out — ``"complete"`` (default) lets
            ``must_complete`` tasks finish; ``"cancel"`` stops everything.
        rate: Maximum task attempts per second across all workers.
        burst: With *rate*, how many attempts may start back-to-back after idle.
        initializer / initargs: Callable run once in each thread that executes
            tasks, before its first task — thread-local state it sets up is
            visible to those tasks.  A failure aborts the queue.
        on_start: ``fn(handle)`` called as each attempt begins.
        on_complete: ``fn(result)`` called as each task finishes.
        on_retry: ``fn(handle, exception)`` called before each retry.

    Example::

        with ThreadQueue(workers=4) as q:
            q.map(process, items, retries=2)
            summary = q.run()
    """

    def _check_task(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> None:
        """Reject async work — thread tasks must be plain sync callables.

        Raises:
            TypeError: If *fn* is not callable, or is an awaitable, a coroutine
                function, or an object with an ``async def __call__``.
        """
        if isawaitable(fn):
            raise TypeError("thread tasks must be callable, not awaitable — use AsyncQueue for async work")
        super()._check_task(fn, args, opts)
        if _is_async_callable(fn):
            raise TypeError("thread tasks must be sync callables, not coroutine functions — use AsyncQueue for async work")

    def _worker_ctx(self, wid: int) -> _Executor:
        """Start the worker's execution thread, running the initializer there.

        Raises:
            BaseException: Whatever the initializer raised.
        """
        return _Executor(f"osiiso-exec-{wid}", self._local, self._initializer, self._initargs)

    def _close_worker_ctx(self, wctx: Any) -> None:
        """Retire the worker's execution thread when the worker exits."""
        wctx.close()

    def _execute(self, t: _Task, ctl: _Ctl, wctx: Any) -> Any:
        """Run one attempt on the worker's execution thread and wait on it, staying responsive to timeout and cancellation.

        Returns:
            The task's return value.

        Raises:
            _Cancelled: If cancellation was requested.
            TimeoutError: If ``opts.timeout`` elapsed.
            RuntimeError: If the execution thread died without producing an outcome.
            Exception: Whatever the task itself raised.
        """
        ex: _Executor = wctx
        wake = threading.Event()
        ctl.wake = wake
        if ctl.cancel_ev.is_set():
            raise _Cancelled
        box: list[tuple[str, Any]] = []
        try:
            thread = ex.submit((t.fn, t.args, box, wake))
        except BaseException:
            # A replacement thread's initializer failed: abort the queue, as a failure at startup does.
            logger.exception("worker initializer failed; aborting queue")
            self._abort(kill=True)
            raise
        deadline = None if t.opts.timeout is None else time.perf_counter() + t.opts.timeout
        while True:
            if box:
                kind, payload = box[0]
                if kind == "e":
                    raise payload
                return payload
            if ctl.cancel_ev.is_set():
                ex.abandon()
                raise _Cancelled
            if not thread.is_alive():
                ex.abandon()
                raise RuntimeError(f"task thread for {t.handle.name!r} died without a result")
            remaining = None if deadline is None else deadline - time.perf_counter()
            if remaining is not None and remaining <= 0:
                ex.abandon()
                raise TimeoutError(f"task {t.handle.name!r} exceeded {t.opts.timeout}s timeout")
            wake.wait(remaining)
