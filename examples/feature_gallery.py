"""A tour of osiiso: every queue, the main options and policies, and resumable fan-out.

Run it from the repository root:

    python examples/feature_gallery.py

Each section is self-contained and prints what it shows. The whole tour takes a few
seconds, most of it spent starting ProcessQueue subprocesses. It writes no files: even
the checkpoint section keeps its store in memory.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable

import osiiso
from osiiso import TaskOptions

# -- Tasks ---------------------------------------------------------------------------
# Defined at module level so ProcessQueue can pickle them.


async def async_fetch(label: str, delay: float = 0.02) -> str:
    await asyncio.sleep(delay)
    return f"async:{label}"


async def async_add(a: int, b: int) -> int:
    await asyncio.sleep(0.01)
    return a + b


async def explode() -> None:
    raise RuntimeError("bad input")


def blocking_fetch(label: str, delay: float = 0.02) -> str:
    time.sleep(delay)
    return f"thread:{label}"


def square(n: int) -> int:
    return n * n


def add(a: int, b: int) -> int:
    return a + b


def spin_forever() -> None:
    """A tight loop with nothing to interrupt: only terminating its process can stop it."""
    while True:
        pass


def fail_once_factory() -> Callable[[], str]:
    attempts = {"count": 0}

    def flaky() -> str:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise RuntimeError("first attempt fails")
        return "retry-ok"

    return flaky


_local = threading.local()


def open_client(dsn: str) -> None:
    """ThreadQueue initializer: runs once in every thread that executes tasks."""
    _local.client = f"client({dsn})"  # stand-in for a database connection or HTTP session


def lookup(key: str) -> str:
    return f"{_local.client}:{key}"


# Flipped to False in the checkpoint section to simulate an outage clearing between two runs.
OUTAGE = {"active": True}


def double(n: int) -> int:
    """Doubles *n*, failing on multiples of 3 while the outage is active."""
    if OUTAGE["active"] and n % 3 == 0:
        raise RuntimeError(f"upstream is down for {n}")
    return n * 2


# -- AsyncQueue ----------------------------------------------------------------------


async def async_queue_gallery() -> None:
    print("\nAsyncQueue")
    events: list[str] = []

    q = osiiso.AsyncQueue(
        workers=3,
        on_start=lambda h: events.append("start"),
        on_complete=lambda r: events.append("complete"),
        on_retry=lambda h, exc: events.append("retry"),
    )

    @q.task(retries=1, retry_delay=0.01, timeout=1, name="decorated-async")
    async def decorated(label: str) -> str:
        return await async_fetch(label)

    q.submit(async_fetch, "urgent", priority=0, must_complete=True, name="urgent-fetch")
    q.map(async_fetch, ["map-a", "map-b"], opts=TaskOptions(group_id="mapped", priority=2, name="mapped-fetch"))
    q.group([(async_add, 2, 3), (async_fetch, "grouped")], group_id="mixed")
    decorated("decorator-call", priority=1)
    # Detached work runs, and run() waits for it, but it stays out of the summary.
    audit = q.submit(async_fetch, "audit", detached=True, metadata={"tenant": "acme"})
    summary = await q.run(strict=True)
    summary.display()
    by_group = sorted(summary.by_group().items(), key=lambda item: item[0] or "")
    print("By group    :", {group or "-": len(results) for group, results in by_group})
    print("Detached    :", audit.value(), audit.metadata, "| in summary:", audit.task_id in summary.by_task_id())
    print("Hooks       :", {kind: events.count(kind) for kind in ("start", "retry", "complete")})

    # A queue can run again and again; each summary covers the work finished since the previous run.
    handles: list[osiiso.TaskHandle] = q.map(async_fetch, [("slow", 0.3), ("fast", 0.01), ("mid", 0.15)])
    await q.start()
    print("as_completed:", [handle.value() async for handle in osiiso.as_completed(handles)])
    await q.shutdown()


# -- Policies and backpressure -------------------------------------------------------


async def policies_gallery() -> None:
    print("\nPolicies and backpressure")

    # fail_first: the first failure cancels everything left, except must_complete work.
    q = osiiso.AsyncQueue(workers=1, fail_policy="fail_first")
    q.submit(explode, priority=0)
    q.map(async_fetch, ["a", "b", "c"], priority=1)
    kept = q.submit(async_fetch, "audit", priority=2, must_complete=True)
    summary = await q.run()
    print("fail_first  :", summary.failed, "failed,", summary.cancelled, "cancelled | must_complete ->", kept.value())

    # A run timeout cancels ordinary work; on_timeout="complete" lets must_complete work finish.
    q = osiiso.AsyncQueue(on_timeout="complete")
    slow = q.submit(asyncio.sleep, 5, name="slow")
    flush = q.submit(async_fetch, "flush", 0.2, must_complete=True)
    summary = await q.run(timeout=0.05)
    print("run timeout :", "timed out" if summary.timed_out else "finished", "| slow ->", slow.status, "| flush ->", flush.status)

    # A bounded AsyncQueue refuses a whole batch that does not fit, before submitting any of it.
    q = osiiso.AsyncQueue(size=3)
    try:
        q.map(async_fetch, ["a", "b", "c", "d"])
    except osiiso.QueueFullError as exc:
        print("bounded     :", exc)
    print("admitted    :", q.pending_count)

    # rate= caps attempts per second across all workers; burst= lets the first few start at once.
    starts: list[float] = []

    async def stamp() -> None:
        starts.append(time.perf_counter())

    q = osiiso.AsyncQueue(workers=4, rate=10, burst=2)
    q.map(stamp, [()] * 4)
    await q.run()
    print(f"rate=10/s   : 4 starts over {starts[-1] - starts[0]:.1f}s (2 at once, then one every 0.1s)")


# -- SharedQueue ---------------------------------------------------------------------


async def shared_queue_gallery() -> None:
    print("\nSharedQueue")
    q = osiiso.SharedQueue(workers=2, mode="infinite")
    async with q:
        server = asyncio.create_task(q.run())  # serve until shutdown()

        def producer(prefix: str) -> list[osiiso.TaskHandle]:
            # Runs on a plain thread: submission marshals onto the queue's loop.
            return q.map(async_fetch, [f"{prefix}-{i}" for i in range(2)])

        # Keep the loop free while producers submit: never block it on a producer thread.
        batches = await asyncio.gather(*(asyncio.to_thread(producer, name) for name in ("alpha", "beta")))
        results = [await handle for batch in batches for handle in batch]  # a TaskHandle is awaitable
        await q.shutdown()
        await server
    print("From threads:", sorted(result.value for result in results))


# -- ThreadQueue ---------------------------------------------------------------------


def thread_queue_gallery() -> None:
    print("\nThreadQueue")
    flaky = fail_once_factory()
    # The initializer runs in each task-executing thread, so thread-local clients reach the tasks.
    with osiiso.ThreadQueue(workers=3, initializer=open_client, initargs=("db://demo",)) as q:
        retried = q.submit(flaky, retries=1, retry_delay=0.01, name="flaky-thread")
        lookups = q.map(lookup, ["a", "b"])
        group: osiiso.SyncTaskGroup = q.group([(blocking_fetch, "grouped"), (add, 10, 5)], group_id="mixed")
        scheduled = q.submit(blocking_fetch, "scheduled", run_at=time.time() + 0.05, must_complete=True)
        q.run(strict=True)
    print("Retried     :", retried.value(), "after", retried.attempts, "attempts")
    print("Thread-local:", [h.value() for h in lookups])
    print("Group values:", group.values())
    print("Scheduled   :", scheduled.value())

    with osiiso.ThreadQueue(workers=3) as q:
        handles = q.map(blocking_fetch, [("slow", 0.3), ("fast", 0.01), ("mid", 0.15)])
        print("Completion  :", [h.value() for h in osiiso.iter_completed(handles, timeout=5)])


# -- ProcessQueue --------------------------------------------------------------------


def process_queue_gallery() -> None:
    print("\nProcessQueue")
    with osiiso.ProcessQueue(workers=2) as q:
        squares = q.group(square, [2, 3, 4], name="square")
        mixed = q.group([(add, 20, 22), (square, 9)], group_id="mixed-process")
        # No thread can stop a tight loop, but a subprocess is terminated and the pool respawns it.
        runaway = q.submit(spin_forever, timeout=0.5)
        after = q.submit(square, 11)
        q.run()
    print("Squares     :", squares.values())
    print("Mixed       :", mixed.values())
    print("Runaway     :", type(runaway.exception()).__name__, "| pool still serving:", after.value())


# -- Shortcuts -----------------------------------------------------------------------


def shortcuts_gallery() -> None:
    print("\nShortcuts: one callable over many inputs, values back in input order")
    print("amap        :", osiiso.run(osiiso.amap(async_fetch, ["x", "y"])))
    print("tmap        :", osiiso.tmap(blocking_fetch, ["x", "y"]))
    print("pmap        :", osiiso.pmap(square, range(5), workers=2))


# -- Checkpoint ----------------------------------------------------------------------


def checkpoint_gallery() -> None:
    print("\nCheckpoint (resumable fan-out)")
    inputs = [1, 2, 3, 4, 5, 6]

    # ":memory:" keeps the demo self-contained; pass a file path to survive a restart.
    with osiiso.Checkpoint() as cp:
        with osiiso.ThreadQueue(workers=3) as q:
            first = q.group(double, inputs, checkpoint=cp)
            q.run()
        print("First pass  :", [f"{h.name}={h.status}" for h in first])
        print("Recorded    :", cp.count("double"), "of", len(inputs))

        # Only successes were recorded, so the failures retry — and now they work.
        OUTAGE["active"] = False
        with osiiso.ThreadQueue(workers=3) as q:
            second = q.group(double, inputs, checkpoint=cp)
            summary = q.run(strict=True)
        print("Second pass :", second.values())
        print(f"Re-ran {summary.total_submitted} of {len(inputs)}; the rest were restored from the checkpoint")


async def async_tour() -> None:
    await async_queue_gallery()
    await policies_gallery()
    await shared_queue_gallery()


def main() -> None:
    osiiso.run(async_tour())
    thread_queue_gallery()
    process_queue_gallery()
    shortcuts_gallery()
    checkpoint_gallery()


if __name__ == "__main__":
    main()
