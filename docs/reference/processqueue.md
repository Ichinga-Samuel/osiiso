# ProcessQueue

`osiiso.ProcessQueue` — process-based task queue for CPU-heavy work in
subprocesses.

Each worker owns a **persistent subprocess**: tasks are shipped over a pipe
and results shipped back, so spawn cost is paid once per worker per run
instead of once per task. A finite `run()` stops its workers when it ends, so
the next `run()` spawns fresh subprocesses; a `mode="infinite"` queue keeps
them for its whole life.  Timeouts and cancellation terminate the subprocess (it is
respawned for the next task), and a crashed worker is reported as that task's
failure while the pool recovers automatically.  Pool subprocesses are
daemonic, so task code must not spawn multiprocessing children of its own.

A per-task `timeout` starts when the task starts executing in the subprocess:
interpreter start-up, imports, and the `initializer` are not charged to it.

An exception raised in a subprocess is re-raised in the parent with its remote
traceback attached as the exception's `__cause__`. An exception that cannot be
rebuilt in the parent (it does not survive pickling) arrives as a
`RuntimeError` that names the original.

```python
from osiiso import ProcessQueue
```

---

## Constructor

```python
ProcessQueue(
    *,
    workers: int | None = None,
    size: int = 0,
    timeout: float | None = None,
    mode: Literal["finite", "infinite"] = "finite",
    fail_policy: Literal["continue", "fail_first"] = "continue",
    on_timeout: Literal["cancel", "complete"] = "complete",
    rate: float | None = None,
    burst: int = 1,
    context: multiprocessing.context.BaseContext | None = None,
    initializer: Callable[..., Any] | None = None,
    initargs: tuple = (),
    on_start: Callable[[SyncTaskHandle], Any] | None = None,
    on_complete: Callable[[TaskResult], Any] | None = None,
    on_retry: Callable[[SyncTaskHandle, BaseException], Any] | None = None,
)
```

Accepts all the same parameters as [`ThreadQueue`](threadqueue.md), plus
`context`; `initializer` and `initargs` run inside each subprocess rather than
in each thread:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `context` | `BaseContext \| None` | `None` | Custom `multiprocessing` context (e.g., `multiprocessing.get_context("spawn")`) |
| `initializer` | `callable` | `None` | Picklable callable run once **inside each subprocess** before it accepts tasks |
| `initargs` | `tuple` | `()` | Arguments passed to `initializer` |

Two differences from `ThreadQueue`:

- With `workers=None`, the pool auto-scales up to `min(32, cpu_count)`
  (one process per core), not `cpu_count × 4`.
- An `initializer` failure is reported as the failure of the task that
  triggered the subprocess spawn, rather than aborting the whole queue.

---

## Pickling Requirements

!!! important "Functions and arguments must be pickleable"
    - Use **top-level module functions** (not lambdas, closures, or nested functions)
    - Use **plain data types** as arguments (strings, numbers, dicts, lists)
    - Always guard the entry point with `if __name__ == "__main__":`

```python
# ✅ Top-level function — pickleable
def compute(n: int) -> int:
    return n * n

# ❌ Lambda — not pickleable
compute = lambda n: n * n

# ❌ Closure — not pickleable
def make_compute():
    def compute(n):
        return n * n
    return compute
```

### Coroutine Functions

`ProcessQueue` supports coroutine functions — they are executed with
`asyncio.run()` in the subprocess:

```python
async def async_compute(data: list) -> dict:
    # Runs in subprocess via asyncio.run()
    return {"result": sum(data)}
```

---

## Task Submission

### `submit(fn, *args, opts=None, **overrides) -> SyncTaskHandle`

Submit a single task. Returns a [`SyncTaskHandle`](handles.md#synctaskhandle).

### `map(fn, iterable, *, opts=None, checkpoint=None, key=None, namespace=None, **overrides) -> list[SyncTaskHandle]`

Submit `fn` once per element. `checkpoint=` accepts a
[`Checkpoint`](checkpoint.md) for resumable fan-out — useful here, since
CPU-heavy batches are the expensive kind to redo.

### `group(tasks, iterable=None, *, group_id=None, opts=None, checkpoint=None, key=None, namespace=None, **overrides) -> SyncTaskGroup`

Submit a batch and return a [`SyncTaskGroup`](groups.md#synctaskgroup).

`map()` and `group()` cancel what they admitted when admission fails part-way,
as on [`AsyncQueue`](asyncqueue.md#task-submission).

### `task(opts=None, **overrides) -> Callable`

Decorator that binds a function to this queue, with or without parentheses
(`@q.task(retries=3)` or `@q.task`). The `@` syntax rebinds the function's
name to the bound task, after which the function can no longer be pickled by
that name and its tasks fail. On a `ProcessQueue`, bind under a different name
instead: `submit_score = q.task(retries=3)(score)`.

---

## Lifecycle

### `start() -> ProcessQueue`

Start the workers; each spawns its subprocess when it takes its first task.
Called automatically by `run()` and `__enter__`.

**Raises:** [`ClosedError`](exceptions.md#closederror) if shutdown has completed.

### `run(timeout=None, *, strict=False, fail_policy=None) -> RunSummary`

Execute all pending tasks and return a [`RunSummary`](runsummary.md) of every
task that finished since the previous `run()` returned, including tasks that
finished before this call on a queue that was already started. **Blocks the
calling thread.**

**Raises:** `ValueError` for a non-positive `timeout` or unknown `fail_policy`;
`RuntimeError` if `run()` is already in progress, or if it is called from one
of the queue's own hooks or done-callbacks;
[`ExecutionError`](exceptions.md#executionerror) if `strict` and any task
failed.

### `join() -> None`

Block until all outstanding tasks complete. Starts the queue if needed.

### `shutdown(*, force=False) -> None`

Stop the queue and its subprocesses. By default all outstanding work finishes
first; `force=True` terminates everything immediately.

### `reset() -> None`

Restore a finished or shut-down queue for reuse: cancels anything still pending
and clears accumulated results. Raises `RuntimeError` during `run()` or
`shutdown()`, or while workers are alive (call `shutdown()` first).

### `clear_results() -> None`

Discard accumulated results.

### `cancel() -> threading.Thread | None`

Force-shutdown the queue. Thread-safe, and safe to call from a hook or
done-callback: it then returns the background thread performing the shutdown,
and `None` otherwise.

Like [`ThreadQueue`](threadqueue.md#lifecycle), the blocking lifecycle methods
(`run()`, `join()`, `shutdown()` without `force`, and `reset()`) raise
`RuntimeError` when called from one of the queue's own hooks or
done-callbacks.

---

## Context Manager

```python
if __name__ == "__main__":
    with ProcessQueue(workers=4) as q:
        q.map(compute, [1, 2, 3, 4])
        summary = q.run()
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

---

## Platform Notes

- **Windows**: Default start method is `spawn`; always use the `if __name__ == "__main__":` guard
- **macOS**: Default start method is `spawn` (same as Windows)
- **Linux**: Default start method is `fork` on Python 3.13 and `forkserver` from Python 3.14, which needs the
  guard just as `spawn` does

Use the `context` parameter to control the start method:

```python
import multiprocessing

ctx = multiprocessing.get_context("spawn")
q = ProcessQueue(workers=4, context=ctx)
```
