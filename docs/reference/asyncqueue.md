# AsyncQueue

`osiiso.AsyncQueue` — asyncio-native task queue with priorities, retries, and
structured concurrency.

```python
from osiiso import AsyncQueue
```

---

## Constructor

```python
AsyncQueue(
    *,
    workers: int | None = None,
    size: int = 0,
    timeout: float | None = None,
    mode: Literal["finite", "infinite"] = "finite",
    fail_policy: Literal["continue", "fail_first"] = "continue",
    on_timeout: Literal["cancel", "complete"] = "complete",
    rate: float | None = None,
    burst: int = 1,
    on_start: Callable[[TaskHandle], Any] | None = None,
    on_complete: Callable[[TaskResult], Any] | None = None,
    on_retry: Callable[[TaskHandle, BaseException], Any] | None = None,
)
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `workers` | `int \| None` | `None` | Fixed worker count. `None` auto-scales up to `min(32, cpu_count × 4)` |
| `size` | `int` | `0` | Max outstanding tasks (`0` = unbounded); `submit()` raises `QueueFullError` when full, and a `map()` / `group()` that does not fit whole is refused without submitting anything |
| `timeout` | `float \| None` | `None` | Queue-level run timeout in seconds |
| `mode` | `str` | `"finite"` | `"finite"` drains and stops; `"infinite"` runs until shutdown |
| `fail_policy` | `str` | `"continue"` | `"continue"` records failures; `"fail_first"` cancels on first failure (spares `must_complete`) |
| `on_timeout` | `str` | `"complete"` | On run timeout, `"complete"` protects must-complete tasks; `"cancel"` stops all |
| `rate` | `float \| None` | `None` | Max task attempts per second across all workers |
| `burst` | `int` | `1` | With `rate`, attempts that may start back-to-back after idle |
| `on_start` | `callable` | `None` | Callback `(handle) -> None` before each attempt |
| `on_complete` | `callable` | `None` | Callback `(result) -> None` after task completion |
| `on_retry` | `callable` | `None` | Callback `(handle, exc) -> None` before retry |

**Raises:** `ValueError` if `size < 0`, `workers <= 0`, `timeout <= 0`, `rate <= 0`, or `burst < 1`, or for an unknown
`mode`, `fail_policy`, or `on_timeout`; `TypeError` for an argument of the wrong type, including a hook that is a
coroutine function (hooks are called, not awaited).

---

## Task Submission

### `submit(fn, *args, opts=None, **overrides) -> TaskHandle`

Submit a single task. Returns a [`TaskHandle`](handles.md#taskhandle).

- Positional `*args` are forwarded to `fn`
- `opts`: Optional base [`TaskOptions`](taskoptions.md)
- `**overrides`: Field overrides applied on top of `opts`

**Raises:** [`ClosedError`](exceptions.md#closederror) if the queue is not
accepting tasks; [`QueueFullError`](exceptions.md#queuefullerror) if a bounded
queue (`size > 0`) is full; `ValueError` if a bare awaitable is submitted with
positional arguments or `retries > 0` (a spent coroutine cannot be re-awaited);
`TypeError` if `fn` is neither callable nor awaitable, if `opts` is not a
`TaskOptions`, or for an unknown option name; `RuntimeError` if called from a
thread other than the one running the queue's event loop, which includes a
sync task submitting to its own queue (use [`SharedQueue`](sharedqueue.md) to
submit from other threads).

Each task runs in a copy of the submitter's `contextvars` context, as a task
created by `asyncio.create_task()` would.

A plain (sync) callable runs on the event loop's **default executor** through
`asyncio.to_thread`, which the rest of your application shares. A per-task
timeout abandons that thread rather than stopping it, so long-blocking sync
work belongs on a [`ThreadQueue`](threadqueue.md). Results accumulate across
runs, so a long-lived `mode="infinite"` queue should call `clear_results()`
periodically.

### `map(fn, iterable, *, opts=None, checkpoint=None, key=None, namespace=None, **overrides) -> list[TaskHandle]`

Submit `fn` once per element. Returns a list of [`TaskHandle`](handles.md#taskhandle) objects.

Element interpretation:

- **tuple** → unpacked as positional args
- **dict** → passed as keyword args via `functools.partial`
- **other** → single positional arg

Pass a [`Checkpoint`](checkpoint.md) as `checkpoint=` to skip elements that
already completed in an earlier run; `key=` and `namespace=` control how those
elements are identified.

`map()` and `group()` check what they submit before admitting it, and if
admission still fails part-way, the tasks already admitted are cancelled.
`map()` reads its iterable as it submits, so on a started queue its first
tasks may already have finished by then: they stay finished.

### `group(tasks, iterable=None, *, group_id=None, opts=None, checkpoint=None, key=None, namespace=None, **overrides) -> TaskGroup`

Submit a batch and return a [`TaskGroup`](groups.md#taskgroup).

- `group([(fn, *args), ...])` — heterogeneous tasks (checkpointing this form requires `namespace=` or an explicit `group_id=`)
- `group(fn, iterable)` — homogeneous tasks (like `map()` with a group handle)

### `task(opts=None, **overrides) -> Callable`

Decorator that binds a function to this queue: `@q.task(retries=3)`, or a bare
`@q.task` when there are no options. See [Bound Tasks](../guides/bound-tasks.md).

---

## Lifecycle

### `await start() -> AsyncQueue`

Bind the event loop and start workers. Called automatically by `run()` and
`__aenter__`. Safe to call multiple times. A queue may be driven by successive
event loops (two `asyncio.run()` calls, say) without `reset()`: whatever is
still pending moves to the new loop.

**Raises:** [`ClosedError`](exceptions.md#closederror) if shutdown has completed.

### `await run(timeout=None, *, strict=False, fail_policy=None) -> RunSummary`

Execute all pending tasks and return a [`RunSummary`](runsummary.md) of every
task that finished since the previous `run()` returned (or since the queue was
created, reset, or had its results cleared). Tasks that finished before this
call, on a queue that was already started, are included; `detached` tasks are
not.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `timeout` | `float \| None` | `None` | Override queue timeout for this run |
| `strict` | `bool` | `False` | Raise [`ExecutionError`](exceptions.md#executionerror) on failure |
| `fail_policy` | `str \| None` | `None` | Override queue fail policy for this run |

**Raises:** `ValueError` for a non-positive `timeout` or unknown `fail_policy`;
`RuntimeError` if `run()` is already in progress, or if it is called from one
of the queue's own tasks; [`ExecutionError`](exceptions.md#executionerror) if
`strict` and any task failed.

### `await shutdown(*, force=False) -> None`

Stop the queue. By default all outstanding work finishes first; `force=True`
cancels all work immediately.

**Raises:** `RuntimeError` if a shutdown without `force` is requested from one
of the queue's own tasks, which it would wait for forever. From inside a task
use `cancel()` or `shutdown(force=True)`.

### `await join() -> None`

Block until all queued tasks complete. Starts the queue if needed.

**Raises:** `RuntimeError` if called from one of the queue's own tasks.

### `reset() -> None`

Restore a finished or shut-down queue for reuse: cancels anything still pending
and clears accumulated results.

**Raises:** `RuntimeError` during `run()` or `shutdown()`, or while workers
are alive (call `shutdown()` first).

### `clear_results() -> None`

Discard accumulated [`TaskResult`](taskresult.md) objects to free memory.

### `cancel() -> asyncio.Task | concurrent.futures.Future | None`

Force-shutdown the queue from any thread; safe to call from inside a task.
Returns the scheduled shutdown (an `asyncio.Task` on the loop's thread, a
`concurrent.futures.Future` from any other), or `None` if the queue never
started.

---

## Async Context Manager

```python
async with AsyncQueue(workers=4) as q:
    q.submit(work, 1)
    summary = await q.run()
# Automatic shutdown on exit
```

On normal exit: graceful drain. On exception: `force=True` shutdown.

---

## Completion-Order Iteration

### `osiiso.as_completed(handles) -> AsyncIterator[TaskHandle]`

Module-level helper; yields handles in completion order (fastest first):

```python
async for handle in osiiso.as_completed(handles):
    print(handle.value())
```

It takes no `timeout`. To bound the loop, wrap it in `asyncio.timeout()`, which raises `TimeoutError` and leaves
unfinished tasks running:

```python
async with asyncio.timeout(30):
    async for handle in osiiso.as_completed(handles):
        print(handle.value())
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
