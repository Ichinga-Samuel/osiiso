# RunSummary

`osiiso.RunSummary` — aggregate summary of a completed queue run.

```python
from osiiso import RunSummary
```

A summary returned by `run()` covers every task that finished since the
previous `run()` returned (or since the queue was created, reset, or had its
results cleared), `detached` tasks excluded. `group.wait()` returns one for
the group's own tasks.

---

## Fields

| Field | Type | Description |
|-------|------|-------------|
| `total_submitted` | `int` | Total tasks covered by this summary |
| `succeeded` | `int` | Succeeded count |
| `failed` | `int` | Failed count |
| `cancelled` | `int` | Cancelled count |
| `timed_out` | `bool` | `True` if run hit a timeout |
| `duration` | `float` | Wall-clock seconds |
| `results` | `tuple[TaskResult, ...]` | All results in order |

---

## Properties

| Property | Type | Description |
|----------|------|-------------|
| `ok` | `bool` | `True` if no failures, cancellations, or timeouts |
| `values` | `tuple[Any, ...]` | Return values of succeeded tasks |
| `errors` | `tuple[TaskResult, ...]` | Failed TaskResult objects |

---

## Methods

### Filtering

| Method | Returns | Description |
|--------|---------|-------------|
| `successes()` | `tuple[TaskResult, ...]` | All succeeded results |
| `cancellations()` | `tuple[TaskResult, ...]` | All cancelled results |

### Lookup

| Method | Returns | Description |
|--------|---------|-------------|
| `by_task_id()` | `dict[str, TaskResult]` | Index by task ID |
| `by_name()` | `dict[str, tuple[TaskResult, ...]]` | Group by name |
| `by_group()` | `dict[str \| None, tuple[TaskResult, ...]]` | Group by group ID |

### Error Handling

| Method | Description |
|--------|-------------|
| `raise_for_errors(*, include_cancelled=False)` | Raise `ExecutionError` if any task failed (or was cancelled, with `include_cancelled=True`) |
| `display()` | Print human-readable summary to stdout |

### Construction

| Method | Description |
|--------|-------------|
| `RunSummary.from_results(results, *, run_start=None, timed_out=False)` | Build a summary from results you already hold, such as `queue.results`. Without `run_start`, `duration` spans the results, from the earliest `created_at` to the latest `finished_at` |
