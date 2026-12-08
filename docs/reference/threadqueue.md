# ThreadQueue

`osiiso.ThreadQueue` — thread-based task queue for blocking synchronous work.

```python
from osiiso import ThreadQueue
```

---

## Constructor

```python
ThreadQueue(
    *,
    workers: int | None = None,
    size: int = 0,
    timeout: float | None = None,
    mode: Literal["finite", "infinite"] = "finite",
    fail_policy: Literal["continue", "fail_first"] = "continue",
    on_timeout: Literal["cancel", "complete"] = "complete",
    rate: float | None = None,
    burst: int = 1,
    initializer: Callable[..., Any] | None = None,
    initargs: tuple = (),
    on_start: Callable[[SyncTaskHandle], Any] | None = None,
    on_complete: Callable[[TaskResult], Any] | None = None,
    on_retry: Callable[[SyncTaskHandle, BaseException], Any] | None = None,
)
```

Accepts all the same parameters as [`AsyncQueue`](asyncqueue.md), plus:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `initializer` | `callable` | `None` | Run once in each thread that executes tasks, before its first task; thread-local state it sets up is visible to those tasks. A failure aborts the queue |
| `initargs` | `tuple` | `()` | Arguments passed to `initializer` |

Unlike `AsyncQueue`, a bounded `ThreadQueue` (`size > 0`) **blocks** `submit()`
until space frees instead of raising, giving natural backpressure. A task or
lifecycle hook that submits back into its own full queue receives
`QueueFullError` instead of deadlocking the worker.

Each worker runs its tasks on a dedicated execution thread that it reuses from
task to task, so there is no per-task thread spawn. Cancellation and per-task
timeouts are event-driven: a timed-out or cancelled attempt is *abandoned* — its
thread keeps running it in the background with the outcome discarded, and the
worker continues on a fresh execution thread (running `initializer` again
there). Python cannot stop a thread, so an abandoned callable that never
returns keeps its thread for the life of the process.

`ThreadQueue` rejects async work at submission: awaitables, coroutine
functions, and objects whose `__call__` is `async def`.

!!! note "Sync callables only"
    `ThreadQueue` raises `TypeError` if you submit an awaitable or coroutine
    function, or anything that is not callable. Use
    [`AsyncQueue`](asyncqueue.md) for async work.

---

## Task Submission

### `submit(fn, *args, opts=None, **overrides) -> SyncTaskHandle`

Submit a single sync task. Returns a [`SyncTaskHandle`](handles.md#synctaskhandle).

### `map(fn, iterable, *, opts=None, checkpoint=None, key=None, namespace=None, **overrides) -> list[SyncTaskHandle]`

Submit `fn` once per element. Same input interpretation as `AsyncQueue.map()`,
and the same [`Checkpoint`](checkpoint.md) support via `checkpoint=`.

### `group(tasks, iterable=None, *, group_id=None, opts=None, checkpoint=None, key=None, namespace=None, **overrides) -> SyncTaskGroup`

Submit a batch and return a [`SyncTaskGroup`](groups.md#synctaskgroup).

`map()` and `group()` cancel what they admitted when admission fails part-way,
as on [`AsyncQueue`](asyncqueue.md#task-submission).

### `task(opts=None, **overrides) -> Callable`

Decorator that binds a sync function to this queue, with or without
parentheses (`@q.task(retries=3)` or `@q.task`).

---

## Lifecycle

### `start() -> ThreadQueue`

Start worker threads. Called automatically by `run()` and `__enter__`.

**Raises:** [`ClosedError`](exceptions.md#closederror) if shutdown has completed.

### `run(timeout=None, *, strict=False, fail_policy=None) -> RunSummary`

Execute all pending tasks and return a [`RunSummary`](runsummary.md) of every
task that finished since the previous `run()` returned, including tasks that
finished before this call on a queue that was already started. **Blocks the
calling thread.**

**Raises:** `ValueError` for a non-positive `timeout` or unknown `fail_policy`;
`RuntimeError` if `run()` is already in progress, or if it is called from one
of the queue's own tasks, hooks, or done-callbacks;
[`ExecutionError`](exceptions.md#executionerror) if `strict` and any task
failed.

### `join() -> None`

Block until all outstanding tasks complete. Starts the queue if needed.

### `shutdown(*, force=False) -> None`

Stop the queue and join all threads. By default all outstanding work finishes
first; `force=True` cancels everything immediately.

### `reset() -> None`

Restore a finished or shut-down queue for reuse: cancels anything still pending
and clears accumulated results. Raises `RuntimeError` during `run()` or
`shutdown()`, or while workers are alive (call `shutdown()` first).

### `clear_results() -> None`

Discard accumulated results.

### `cancel() -> threading.Thread | None`

Force-shutdown the queue. Thread-safe, and safe to call from inside a task: it
then returns the background thread performing the shutdown, and `None`
otherwise.

!!! note "Calling lifecycle methods from inside the queue"
    `run()`, `join()`, `shutdown()` without `force`, and `reset()` raise
    `RuntimeError` when called from one of the queue's own tasks, hooks, or
    done-callbacks, because they would wait for their own caller. Use
    `cancel()` or `shutdown(force=True)` there.

---

## Context Manager

```python
with ThreadQueue(workers=4) as q:
    q.submit(work, 1)
    summary = q.run()
# Automatic shutdown
```

---

## Properties

| Property | Type | Description |
|----------|------|-------------|
| `active_count` | `int` | Tasks currently executing |
| `pending_count` | `int` | Tasks waiting to execute (queued or scheduled) |
| `closed` | `bool` | `True` after shutdown completes |
| `results` | `tuple[TaskResult, ...]` | Snapshot of all accumulated results |
| `stats` | `dict` | `{"pending", "active", "scheduled", "completed", "workers", "closed"}` |
