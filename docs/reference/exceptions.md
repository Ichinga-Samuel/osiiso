# Exceptions

All of osiiso's own exception classes descend from `OsiisoError`.

```python
from osiiso import OsiisoError, ClosedError, QueueFullError, ExecutionError
```

Misuse is reported with the built-in exceptions instead: `TypeError` and
`ValueError` for invalid arguments, `RuntimeError` for a call made at the wrong
time (a second `run()` while one is in progress, or a blocking lifecycle call
from inside the queue), and `TimeoutError` when a blocking wait on a handle or
group runs out of time.

---

## OsiisoError

Base exception for the osiiso package. Catch this to handle every
osiiso-specific error:

```python
try:
    summary = await q.run()
except osiiso.OsiisoError:
    ...
```

---

## ClosedError

Raised when a task is submitted to a queue that is closed or shutting down.

Thrown by `submit()`, `map()`, and `group()` after `shutdown()` has been called
or after the context manager block exits. `start()` and `run()` raise it too on
a queue that has been shut down; `reset()` reopens the queue.

```python
await q.shutdown()
q.submit(work, 1)  # raises ClosedError
```

**Inherits from:** `OsiisoError`

---

## QueueFullError

Raised by `AsyncQueue.submit()` when a bounded queue (`size > 0`) already has
`size` outstanding tasks, and by `AsyncQueue.map()` / `group()` when the whole
batch does not fit, in which case nothing is submitted. Sync queues normally block on `submit()`; a task or
lifecycle hook that re-enters its own full sync queue raises instead, because
blocking there would deadlock the worker that must free capacity.

```python
q = osiiso.AsyncQueue(size=100)
q.submit(work, 1)  # raises QueueFullError once 100 tasks are outstanding
```

**Inherits from:** `OsiisoError`

---

## ExecutionError

Raised when one or more tasks fail (or are cancelled) during queue execution.

| Attribute | Type | Description |
|-----------|------|-------------|
| `results` | `tuple[TaskResult, ...]` | The offending TaskResult objects |

Raised by:

- `q.run(strict=True)`
- `summary.raise_for_errors()`
- `group.values()` and `amap()`/`tmap()`/`pmap()` (when any task failed **or was cancelled**)

The first failed task's own exception is chained as the error's `__cause__`, so
the traceback shows what actually went wrong.

```python
try:
    summary = await q.run(strict=True)
except osiiso.ExecutionError as e:
    print(f"{len(e.results)} task(s) failed")
    for r in e.results:
        print(f"  {r.name}: {r.message}")
```

**Inherits from:** `OsiisoError`
