# Handles

Task handles are lightweight objects for awaiting, inspecting, and cancelling
individual submitted tasks.

```python
from osiiso import TaskHandle, SyncTaskHandle
```

---

## TaskHandle

Returned by [`AsyncQueue.submit()`](asyncqueue.md). **Awaitable** — use
`await handle` or `await handle.wait()`.

### Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `await handle` | `TaskResult` | Await until the task finishes |
| `await wait()` | `TaskResult` | Same as `await handle`; safe for concurrent callers |
| `result()` | `TaskResult` | Get result immediately; raises `asyncio.InvalidStateError` if pending |
| `value()` | `Any` | Get return value; re-raises exception on failure, `asyncio.CancelledError` on cancel |
| `cancel()` | `bool` | Request cancellation; `False` if already done |
| `done()` | `bool` | `True` if task has a final result |
| `cancelled()` | `bool` | `True` if status is `"cancelled"` |
| `exception()` | `BaseException \| None` | The exception, or `None`; raises if pending |
| `add_done_callback(fn)` | `None` | Call `fn(handle)` when the task finishes (immediately if already done) |

`add_done_callback()` takes a plain function: a coroutine function raises
`TypeError`, because a callback is called, not awaited. An exception raised by
a callback is logged, never raised.

### Properties

| Property | Type | Description |
|----------|------|-------------|
| `task_id` | `str` | Unique hex identifier |
| `name` | `str` | Human-readable name |
| `priority` | `int \| float` | Scheduling priority |
| `must_complete` | `bool` | Protected from run timeouts and `fail_first` aborts |
| `created_at` | `float` | `perf_counter` submission timestamp |
| `group_id` | `str \| None` | Group identifier |
| `detached` | `bool` | Excluded from `run()` aggregation |
| `scheduled_for` | `float \| None` | Absolute `perf_counter` target start time |
| `metadata` | `Any` | User data from `TaskOptions.metadata` |
| `status` | `str` | `"pending"`, `"running"`, `"retrying"`, `"succeeded"`, `"failed"`, or `"cancelled"` |
| `attempts` | `int` | Number of execution attempts |

### Example

```python
async with osiiso.AsyncQueue(workers=2) as q:
    handle = q.submit(fetch, "https://example.com", retries=2)

    # Await the result
    result = await handle
    print(result.status)   # "succeeded"
    print(handle.value())  # Return value of fetch()
```

---

## SyncTaskHandle

Returned by [`ThreadQueue.submit()`](threadqueue.md) and
[`ProcessQueue.submit()`](processqueue.md). All methods **block** the calling
thread.

### Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `wait(timeout=None)` | `TaskResult` | Block until done; raises `TimeoutError` on expiry |
| `result()` | `TaskResult` | Get result immediately; raises `RuntimeError` if pending |
| `value()` | `Any` | Get return value; re-raises exception on failure, `concurrent.futures.CancelledError` on cancel |
| `cancel()` | `bool` | Request cancellation; `False` if already done |
| `done()` | `bool` | `True` if task has a final result |
| `cancelled()` | `bool` | `True` if status is `"cancelled"` |
| `exception()` | `BaseException \| None` | The exception, or `None`; raises if pending |
| `add_done_callback(fn)` | `None` | Call `fn(handle)` when the task finishes (immediately if already done); same rules as on `TaskHandle` |

### Properties

Same as `TaskHandle` (except `SyncTaskHandle` is not awaitable).

### Example

```python
with osiiso.ThreadQueue(workers=2) as q:
    handle = q.submit(write_file, path, must_complete=True)

    # Block until done
    result = handle.wait(timeout=5)
    print(result.status)
    print(handle.value())
```

---

## Status Values

Both handle types expose a `status` property with these possible values:

| Status | Meaning |
|--------|---------|
| `"pending"` | Submitted but not yet started |
| `"running"` | Currently executing |
| `"retrying"` | Failed, waiting for retry |
| `"succeeded"` | Completed successfully |
| `"failed"` | All attempts exhausted |
| `"cancelled"` | Cancelled before or during execution |
