"""SharedQueue — an :class:`~osiiso.AsyncQueue` that accepts submissions from any thread.

Execution still happens on the single event loop the queue is bound to (the
*shared loop*); only the submission plane changes.  ``submit()``, ``map()``,
and ``group()`` calls from foreign threads are marshaled onto the loop with
``call_soon_threadsafe`` and block until the loop admits the work, so
:class:`~osiiso.ClosedError` and :class:`~osiiso.QueueFullError` raise at the
call site exactly as they do on the loop thread.
"""

from __future__ import annotations

import concurrent.futures
from collections.abc import Callable
from typing import Any

from .asyncqueue import AsyncQueue
from .exceptions import ClosedError
from .handle import TaskHandle
from .options import TaskOptions


class SharedQueue(AsyncQueue):
    """Asyncio task queue with a thread-safe submission plane.

    Accepts the same constructor arguments as :class:`~osiiso.AsyncQueue`.
    Typical use is a long-lived queue serving one event loop while plain
    threads produce work::

        q = SharedQueue(workers=4, mode="infinite")

        def producer():                      # runs on any thread
            for item in source:
                q.submit(work, item, retries=2)

        async def main():
            async with q:                    # binds the shared loop
                threading.Thread(target=producer).start()
                await q.run()                # serve until shutdown()

    A cross-thread submission blocks the caller for one loop round-trip and
    returns the fully registered :class:`~osiiso.TaskHandle`.  Producer
    threads can observe completion with ``handle.add_done_callback`` (or poll
    ``handle.done()``); ``await handle`` works from any coroutine, including
    ones running on other event loops.

    Note:
        Thread-safe submission is guaranteed once the queue has started and
        while its loop is running — hand the queue to producer threads only
        after ``start()`` / ``__aenter__``.  Before that, submission is
        single-threaded, exactly like :class:`~osiiso.AsyncQueue`.  ``run()``,
        ``join()``, ``shutdown()``, and ``reset()`` still belong to the owning
        loop; ``queue.cancel()`` and ``handle.cancel()`` are safe from any
        thread.  Avoid submitting from another *event loop's* thread — the
        round-trip would block that loop briefly.

    Warning:
        Never block the queue's own loop while a producer thread may be
        submitting — for example by calling ``thread.join()`` inside a
        coroutine.  The submission waits for the loop and the loop waits for
        the thread, so both wait forever.  Await ``asyncio.to_thread(thread.join)``
        instead.
    """

    def _enqueue(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> TaskHandle:
        """Admit one task on the loop thread, marshaling the call there from any other thread.

        A queue that is already closed is refused on the calling thread, without the round-trip.
        """
        self._check_accepting()
        return self._marshal(super()._enqueue, fn, args, opts)

    def _batch(self, call: Callable[..., Any], /, *args: Any) -> Any:
        """Run a whole ``map()`` / ``group()`` in one loop round-trip rather than one per task."""
        return self._marshal(call, *args)

    def _marshal(self, call: Callable[..., Any], /, *args: Any) -> Any:
        """Run *call* on the queue's loop thread and block the caller until it returns.

        Raises:
            ~osiiso.ClosedError: If the loop stops before the call is processed.
            Exception: Whatever *call* raised, re-raised at the call site.
        """
        loop = self._loop
        if loop is None or not loop.is_running() or self._on_loop_thread():
            return call(*args)
        # call_soon_threadsafe runs _commit in a copy of this thread's context, so the task inherits the producer's.
        fut: concurrent.futures.Future[Any] = concurrent.futures.Future()

        def _commit() -> None:
            """Loop-side half of the round-trip: run *call* and settle the caller's future."""
            try:
                fut.set_result(call(*args))
            except BaseException as exc:
                fut.set_exception(exc)

        try:
            loop.call_soon_threadsafe(_commit)
        except RuntimeError:
            raise ClosedError("queue loop is closed") from None
        while True:
            try:
                return fut.result(timeout=1.0)
            except concurrent.futures.TimeoutError:
                if fut.done():
                    return fut.result()
                if loop.is_closed() or not loop.is_running():
                    raise ClosedError("queue loop closed before the submission was processed") from None
