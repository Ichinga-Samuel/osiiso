# Installation

## Requirements

- **Python 3.13** or newer
- No runtime dependencies

## Install from PyPI

```bash
pip install osiiso
```

Or with [uv](https://docs.astral.sh/uv/):

```bash
uv add osiiso
```

## Optional: uvloop

For improved async performance on Linux and macOS, install with uvloop support:

```bash
pip install "osiiso[uvloop]"
```

!!! note "uvloop availability"
    `uvloop` is not available on Windows, so the extra installs nothing there.
    When `osiiso.run()` detects that uvloop is installed, it uses it
    automatically. Pass `use_uvloop=False` to force the stdlib event loop.

## Development Install

Clone the repository and create the environment with [uv](https://docs.astral.sh/uv/):

```bash
git clone https://github.com/Ichinga-Samuel/osiiso.git
cd osiiso
uv sync
```

`uv sync` installs both development dependency groups. With pip 25.1 or newer, use
`pip install -e . --group dev --group docs` instead.

| Dependency group | Packages |
|------------------|----------|
| `dev` | build, coverage, mypy, pytest, pytest-asyncio, pytest-timeout, ruff, twine |
| `docs` | mkdocs, mkdocs-material, pymdown-extensions |

The package itself has one extra, `uvloop`, which installs uvloop ≥ 0.24 (nothing on Windows).

## Verify Installation

```python
import osiiso
print(osiiso.__all__)
```

Expected output (22 names):

```
['AsyncQueue', 'SharedQueue', 'ThreadQueue', 'ProcessQueue', 'TaskHandle',
 'SyncTaskHandle', 'TaskGroup', 'SyncTaskGroup', 'as_completed', 'iter_completed',
 'TaskOptions', 'TaskResult', 'RunSummary', 'Checkpoint', 'OsiisoError',
 'ClosedError', 'QueueFullError', 'ExecutionError', 'run', 'amap', 'tmap', 'pmap']
```

From 1.2.0, `osiiso.__version__` holds the installed version:

```python
print(osiiso.__version__)
```

!!! note "Free-threaded Python"
    osiiso is tested on the standard (GIL) builds of CPython 3.13 and 3.14.
    The free-threaded builds (`3.13t`, `3.14t`) have not been validated yet.

## Upgrading to 1.2

No public name was removed or renamed. These behaviour changes are the ones most likely to affect existing code; the
[changelog](https://github.com/Ichinga-Samuel/osiiso/blob/master/CHANGELOG.md) has the complete list.

- **Run summaries.** `run()` reports every task that finished since the previous `run()` returned, including tasks
  that completed before it was called (inside `with ThreadQueue() as q:`, say), and `strict=True` raises for their failures.
- **Lifecycle calls from inside a queue.** `run()`, `join()`, `shutdown()` without `force`, and `reset()` raise `RuntimeError`
  when called from the queue's own tasks, hooks, or done-callbacks. Use `cancel()` or `shutdown(force=True)` there.
- **`map()` and `group()` cancel a failed batch.** What they submit is checked before it is admitted, and if admission
  still fails part-way, the tasks already admitted are cancelled (on a started queue, those that already finished stay
  finished).
- **Checkpoints.** Under a default namespace, results are tied to the callable that recorded them, its code and its
  configuration: differently configured callables (`prod.fetch`, `staging.fetch`) no longer restore each other's
  results. A lambda checkpointed without `namespace=`, a lambda or bare awaitable in a checkpointed `group([...])`
  without `key=`, and a `key=` that returns `None` now raise. Inputs recorded by 1.1 for list inputs or under a
  partial's namespace, and by a function since moved to another module, run once more; so do a callable's inputs
  after a restart when its configuration changes from run to run (pass `namespace=` there). Stores are upgraded in
  place. See [Namespaces](guides/resumable-runs.md#namespaces).
- **Stricter arguments.** `submit()` raises `TypeError` for a non-callable, `opts=` must be a `TaskOptions`, and hooks
  and done-callbacks must be plain functions: a coroutine function raises `TypeError`.
- **`AsyncQueue` context and threads.** Tasks run in a copy of the submitter's `contextvars` context, as with
  `asyncio.create_task()`, and `submit()` from a thread other than the loop's raises `RuntimeError`: use `SharedQueue`.
