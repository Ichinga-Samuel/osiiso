"""ProcessQueue — process-backed task queue for CPU-bound work.

Each worker owns a **persistent** subprocess: tasks are shipped over a pipe
and results shipped back, so spawn cost is paid once per worker per run
instead of once per task.  A finite ``run()`` stops its workers when it ends,
so the next ``run()`` spawns fresh subprocesses; a ``mode="infinite"`` queue
keeps them for its whole life.  Timeouts and cancellation terminate the subprocess (it is
respawned for the next task), which makes them effective even against
tight native loops.

Standard :mod:`multiprocessing` semantics apply: wherever subprocesses are
spawned rather than forked (Windows, macOS, and Linux from Python 3.14) a
script that uses :class:`ProcessQueue` must guard its entry point with
``if __name__ == "__main__":``.
"""

from __future__ import annotations

import asyncio
import multiprocessing
import pickle
import signal
import threading
import time
import traceback
from collections.abc import Callable
from inspect import isawaitable, iscoroutinefunction
from multiprocessing import connection as mp_conn
from multiprocessing.context import BaseContext
from multiprocessing.reduction import ForkingPickler
from typing import Any

from .core import FailPolicy, QueueMode, TimeoutPolicy, _describe, _Task
from .handle import SyncTaskHandle
from .options import TaskOptions
from .result import TaskResult
from .sync import _Cancelled, _Ctl, _SyncQueue


def _run_callable(fn: Any, args: tuple[Any, ...]) -> Any:
    """Call *fn* inside the subprocess, driving coroutines with :func:`asyncio.run`.

    Returns:
        The task's return value, resolved if it was awaitable.
    """
    if iscoroutinefunction(fn):
        return asyncio.run(fn(*args))
    result = fn(*args)
    if isawaitable(result):
        return asyncio.run(_await(result))
    return result


async def _await(awaitable: Any) -> Any:
    """Await *awaitable* so it can be driven by :func:`asyncio.run`."""
    return await awaitable


class _RemoteTraceback(Exception):
    """The traceback of an exception raised inside a pool subprocess, as text.

    A traceback cannot cross the process boundary, so the parent attaches this
    as the ``__cause__`` of the exception it re-raises: the subprocess's stack
    is then printed above the parent's.
    """

    def __init__(self, text: str) -> None:
        """Keep the formatted traceback *text*."""
        super().__init__(text)
        self.text = text

    def __str__(self) -> str:
        """Return the remote traceback, set off in triple quotes."""
        return f'\n"""\n{self.text}"""'


def _error_frame(exc: BaseException) -> tuple[str, tuple[BaseException, str]]:
    """Build the reply for something that raised in the subprocess.

    The exception travels with its formatted traceback.  One that does not
    survive a pickle round-trip (a custom ``__init__`` signature, an
    unpicklable attribute) is replaced by a :class:`RuntimeError` that names
    it, so the parent always receives something it can raise.
    """
    text = "".join(traceback.format_exception(exc))
    try:
        pickle.loads(ForkingPickler.dumps(exc))
    except Exception as why:
        exc = RuntimeError(
            f"task raised {type(exc).__qualname__}: {_describe(exc)} "
            f"(the exception object could not be sent back from the worker process: {why!r})"
        )
    return "e", (exc, text)


def _send_safe(conn: Any, payload: tuple[str, Any]) -> None:
    """Send *payload* over *conn*, degrading to an error frame when it will not pickle."""
    try:
        conn.send(payload)
    except Exception as exc:
        try:
            conn.send(("e", (RuntimeError(f"task result could not be pickled: {exc}"), None)))
        except Exception:
            pass


def _pool_main(conn: Any, initializer: Any, initargs: tuple[Any, ...]) -> None:
    """Entry point of a pool subprocess: run tasks from the pipe until told to stop.

    A task arrives as ``(fn, args, ack)``.  With *ack* set (the attempt has a
    time limit) the subprocess first replies ``("s", None)`` — "started" — so
    that the limit measures the task and not this process's start-up.  It then
    replies with ``("v", value)`` or ``("e", (exception, traceback_text))``,
    and exits on a ``None`` message or a closed pipe.

    Args:
        conn: The child end of the pipe to the coordinating worker thread.
        initializer: Callable run once before serving tasks; a failure is reported and ends the process.
        initargs: Positional arguments for *initializer*.
    """
    try:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    except (ValueError, OSError):
        pass
    if initializer is not None:
        try:
            initializer(*initargs)
        except BaseException as exc:
            _send_safe(conn, _error_frame(exc))
            conn.close()
            return
    while True:
        try:
            msg = conn.recv()
        except (EOFError, OSError):
            return
        except BaseException as exc:
            # The message frame was consumed but its payload would not unpickle
            # (e.g. the callable lives in __main__). Report and keep serving.
            error = RuntimeError(f"could not unpickle task in worker (is the callable importable?): {exc!r}")
            _send_safe(conn, ("e", (error, "".join(traceback.format_exception(exc)))))
            continue
        if msg is None:
            break
        fn, args, ack = msg
        if ack:
            try:
                conn.send(("s", None))
            except Exception:
                return  # The parent is gone.
        try:
            value = _run_callable(fn, args)
        except BaseException as exc:
            _send_safe(conn, _error_frame(exc))
        else:
            _send_safe(conn, ("v", value))
    conn.close()


class _Slot:
    """One worker's persistent subprocess and its pipe.

    A subprocess that has been sent ``terminate()`` is marked stale and
    replaced on the next :meth:`ensure`, even if it has not died yet — so a
    late interrupt can never hand the next task to a dying process.  Attempts
    are numbered, and an interrupt names the attempt it is aimed at, so one
    that arrives after its attempt has finished cannot kill the next task.
    """

    __slots__ = ("_ctx", "_init", "_initargs", "proc", "conn", "lock", "stale", "attempt")

    def __init__(self, ctx: Any, initializer: Any, initargs: tuple[Any, ...]) -> None:
        """Record how to spawn the subprocess; nothing starts until :meth:`ensure`.

        Args:
            ctx: Multiprocessing context supplying the start method.
            initializer: Callable run once inside the subprocess.
            initargs: Positional arguments for *initializer*.
        """
        self._ctx = ctx
        self._init = initializer
        self._initargs = initargs
        self.proc: Any = None
        self.conn: Any = None
        self.lock = threading.Lock()
        self.stale = False
        self.attempt = 0

    def advance(self) -> int:
        """Move on to the next attempt number (called when an attempt begins and again when it ends).

        Returns:
            The new attempt number.
        """
        with self.lock:
            self.attempt += 1
            return self.attempt

    def ensure(self) -> None:
        """Spawn (or respawn) the subprocess unless a live, untouched one is ready."""
        with self.lock:
            if self.proc is not None and not self.stale and self.proc.is_alive():
                return
            self._close_locked(graceful=False)
            parent, child = self._ctx.Pipe()
            proc = self._ctx.Process(target=_pool_main, args=(child, self._init, self._initargs), name="osiiso-pool-worker", daemon=True)
            try:
                proc.start()
            except BaseException:
                parent.close()
                child.close()
                raise
            child.close()
            self.proc, self.conn, self.stale = proc, parent, False

    def terminate(self, attempt: int | None = None) -> None:
        """Kill the subprocess (used by cancellation) and mark the slot for respawn; safe from any thread.

        Args:
            attempt: When given, act only if that attempt is still the one in flight.
        """
        with self.lock:
            if attempt is not None and attempt != self.attempt:
                return
            self.stale = True
            p = self.proc
            if p is not None and p.is_alive():
                try:
                    p.terminate()
                except (OSError, ValueError):
                    pass

    def reap(self) -> int | None:
        """Collect a dead or killed subprocess, escalating to ``kill`` if it lingers.

        Returns:
            Its exit code, or ``None`` if the slot had no process.
        """
        with self.lock:
            p = self.proc
            if p is None:
                return None
            p.join(timeout=2.0)
            if p.is_alive():
                p.kill()
                p.join(timeout=2.0)
            code = p.exitcode
            self._close_locked(graceful=False)
            return code

    def close(self) -> None:
        """Shut the subprocess down gracefully (send stop, then escalate)."""
        with self.lock:
            self._close_locked(graceful=True)

    def _close_locked(self, *, graceful: bool) -> None:
        """Drop the pipe and stop the process, escalating join → terminate → kill (lock held).

        Args:
            graceful: Ask the subprocess to exit first and allow it longer to do so.
        """
        p, c = self.proc, self.conn
        self.proc = self.conn = None
        if c is not None:
            if graceful and p is not None and p.is_alive():
                try:
                    c.send(None)
                except Exception:
                    pass
            try:
                c.close()
            except Exception:
                pass
        if p is not None:
            p.join(timeout=2.0 if graceful else 0.5)
            if p.is_alive():
                p.terminate()
                p.join(timeout=1.0)
            if p.is_alive():
                p.kill()
                p.join(timeout=1.0)


class ProcessQueue(_SyncQueue):
    """Process-backed task queue for CPU-bound work.

    Use as a context manager: on ``__exit__`` the queue drains remaining
    tasks before stopping workers, or terminates everything if the block
    raised.

    Tasks and their arguments must be picklable (standard spawn rules; guard
    script entry points with ``if __name__ == "__main__":``).  Coroutine
    functions are supported (executed with :func:`asyncio.run` in the
    subprocess).  Pool subprocesses are daemonic, so task code must not
    spawn multiprocessing children of its own.

    Args:
        workers: Fixed number of worker subprocesses.  ``None`` (default)
            scales with the backlog up to ``min(32, cpu_count)``.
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
        context: Optional multiprocessing context controlling the start method
            (``"spawn"``, ``"fork"``, ``"forkserver"``).
        initializer / initargs: Picklable callable run once inside each
            subprocess before it accepts tasks; a failure is reported as the
            failure of the task that triggered the spawn.
        on_start: ``fn(handle)`` called as each attempt begins.
        on_complete: ``fn(result)`` called as each task finishes.
        on_retry: ``fn(handle, exception)`` called before each retry.

    Example::

        with ProcessQueue(workers=4) as q:
            q.map(crunch, datasets, timeout=60)
            summary = q.run()
    """

    _auto_scale = (1, 1)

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
        context: BaseContext | None = None,
        initializer: Callable[..., Any] | None = None,
        initargs: tuple[Any, ...] = (),
        on_start: Callable[[SyncTaskHandle], Any] | None = None,
        on_complete: Callable[[TaskResult], Any] | None = None,
        on_retry: Callable[[SyncTaskHandle, BaseException], Any] | None = None,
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
            initializer=initializer,
            initargs=initargs,
            on_start=on_start,
            on_complete=on_complete,
            on_retry=on_retry,
        )
        self._ctx = context or multiprocessing.get_context()

    def _check_task(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> None:
        """Reject bare awaitables — process tasks must be picklable callables.

        Raises:
            TypeError: If *fn* is an awaitable, or is not callable.
        """
        if isawaitable(fn):
            raise TypeError("process tasks must be callable, not awaitable")
        super()._check_task(fn, args, opts)

    def _worker_ctx(self, wid: int) -> _Slot:
        """Give the worker its own subprocess slot (spawned lazily on first use)."""
        # The initializer runs inside the subprocess, not the coordinator thread.
        return _Slot(self._ctx, self._initializer, self._initargs)

    def _close_worker_ctx(self, wctx: Any) -> None:
        """Shut down the worker's subprocess when the worker exits."""
        if wctx is not None:
            wctx.close()

    def _execute(self, t: _Task, ctl: _Ctl, wctx: Any) -> Any:
        """Ship one attempt to the worker's subprocess and wait for its reply.

        Cancellation and timeout both terminate the subprocess, which is
        respawned for the next task.

        Returns:
            The task's return value.

        Raises:
            _Cancelled: If cancellation was requested.
            TimeoutError: If ``opts.timeout`` elapsed.
            RuntimeError: If the subprocess died or its reply could not be read.
            Exception: Whatever the task itself raised.
        """
        slot: _Slot = wctx
        if ctl.cancel_ev.is_set():
            raise _Cancelled
        slot.ensure()
        ctl.slot = (slot, slot.advance())
        try:
            return self._exchange(t, ctl, slot)
        finally:
            ctl.slot = None
            slot.advance()  # An interrupt still on its way for this attempt now matches nothing.

    def _exchange(self, t: _Task, ctl: _Ctl, slot: _Slot) -> Any:
        """Send one attempt down the slot's pipe and wait for the reply, the process's death, or the deadline.

        The deadline is armed when the subprocess reports that it has started
        the attempt, so interpreter start-up, imports, and the initializer are
        not charged to the task's time limit.

        Returns:
            The task's return value.

        Raises:
            _Cancelled: If cancellation was requested.
            TimeoutError: If ``opts.timeout`` elapsed.
            RuntimeError: If the subprocess died or its reply could not be read.
            Exception: Whatever the task itself raised.
        """
        if ctl.cancel_ev.is_set():
            slot.terminate()
            slot.reap()
            raise _Cancelled
        conn, proc = slot.conn, slot.proc
        timeout = t.opts.timeout
        try:
            conn.send((t.fn, t.args, timeout is not None))
        except OSError:
            pass  # The subprocess already exited (e.g. its initializer failed); the wait below reports why.
        deadline: float | None = None
        while True:
            remaining = None if deadline is None else max(0.0, deadline - time.perf_counter())
            ready = mp_conn.wait([conn, proc.sentinel], timeout=remaining)
            if conn in ready:
                try:
                    frame = conn.recv_bytes()
                except Exception:
                    code = slot.reap()
                    if ctl.cancel_ev.is_set():
                        raise _Cancelled from None
                    raise RuntimeError(f"worker process died (exit code {code})") from None
                try:
                    kind, payload = pickle.loads(frame)
                except Exception as exc:
                    # The frame arrived whole, so the subprocess is healthy: only its payload will not rebuild here.
                    raise RuntimeError(f"task result could not be unpickled in the parent process: {exc!r}") from exc
                if kind == "s":
                    if timeout is not None:
                        deadline = time.perf_counter() + timeout
                    continue
                if kind == "e":
                    error, remote_traceback = payload
                    if remote_traceback is not None:
                        error.__cause__ = _RemoteTraceback(remote_traceback)
                    raise error
                return payload
            if proc.sentinel in ready:
                code = slot.reap()
                if ctl.cancel_ev.is_set():
                    raise _Cancelled
                raise RuntimeError(f"worker process died (exit code {code})")
            # Neither fired: the per-task deadline expired.
            slot.terminate()
            slot.reap()
            raise TimeoutError(f"task {t.handle.name!r} exceeded {t.opts.timeout}s timeout")
