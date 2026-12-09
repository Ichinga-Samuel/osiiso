# Changelog

All notable changes to this project are documented in this file.

This project follows semantic versioning where practical:

- **Major** versions may include breaking API changes.
- **Minor** versions add backward-compatible features.
- **Patch** versions fix bugs, tighten documentation, or improve internals.

---

## [Unreleased]

### Packaging

- The `uvloop` extra now requires `uvloop>=0.24.0`.
- The `dev` and `docs` extras are now dependency groups, so they no longer appear in the published metadata.
  `uv sync` installs both. With pip 25.1 or newer, use `pip install -e . --group dev --group docs`.
- The `dev` and `docs` groups require the current release of each tool. `dev` no longer installs `mkdocs`
  (`docs` provides it) or the `coverage[toml]` extra (Python 3.11+ reads TOML natively).
- pytest now refuses to run with pytest-asyncio older than 1.5.0 or pytest-timeout older than 2.4.0.
- Removed setuptools settings that repeated its defaults. The wheel and sdist contents are unchanged.

---

## [1.2.0] — 2026-12-08

A reliability release. A full audit of the queue engines found and fixed a number of hangs, lost results, and wrong restores, and tightened what the queues accept. No public name was removed or renamed, but several behaviours changed on purpose: read **Compatibility** before upgrading.

### Added

- `osiiso.__version__`.
- `@q.task` works with or without parentheses.
- An `AsyncQueue` can be driven by one event loop after another (two `asyncio.run()` calls on the same queue) without `reset()`. Work that is still pending, including delayed tasks, moves to the new loop.
- Exceptions raised inside a `ProcessQueue` subprocess keep their traceback: it is attached as the exception's `__cause__`, so the subprocess's stack is printed above the parent's.
- `ExecutionError` raised by `run(strict=True)`, `raise_for_errors()`, and `group.values()` chains the first failure's own exception as its `__cause__`, so the traceback shows what actually went wrong. `ExecutionError` can now be pickled.
- `RunSummary.from_results()` no longer requires `run_start` or `timed_out`, so you can summarise results you already hold (such as `queue.results`). Without `run_start`, `duration` spans the results themselves.
- `submit()`, `map()`, `group()`, and `@q.task()` are statically typed per queue: `AsyncQueue.submit()` returns `TaskHandle`, `ThreadQueue.group()` returns `SyncTaskGroup`, and so on. `start()`, `__enter__`, and `__aenter__` return `Self`. `Checkpoint` accepts any path-like object.
- On Windows with Python 3.13, Ctrl+C now interrupts a thread blocked in `run()`, `join()`, `handle.wait()`, `group.wait()`, `iter_completed()`, or a `submit()` waiting for room. (Python 3.14 does this by itself.)

### Changed

- **`run()` reports every task that finished since the previous `run()` returned**, not only those that happened to finish while it was executing. On a queue that is already started (`with ThreadQueue() as q:`), workers begin as soon as tasks are submitted, so fast tasks used to finish before `run()` was called and were left out of its summary: a `map()` of 20,000 small tasks reported as few as 1,000, and `run(strict=True)` passed although tasks had failed. `clear_results()` and `reset()` start the window afresh.
- **`map()` and `group()` leave nothing behind when they fail.** What a batch submits is validated before anything is admitted, and if admission still fails part-way — the iterable raises, an entry is refused, the queue is shut down or halted meanwhile — the tasks already admitted are cancelled. Previously they kept running with their handles lost. `map()` still reads its iterable as it submits, so a bounded queue's back-pressure limits how much of the input is in memory; on a started queue the first tasks may therefore have finished before the failure, and they stay finished.
- **A `ProcessQueue` per-task `timeout` starts when the task starts executing.** Interpreter start-up, imports, and the `initializer` are no longer charged to it. Before, a timeout shorter than the subprocess's start-up time failed every task: each timeout killed the subprocess, so the next task paid the start-up again.
- **`AsyncQueue` tasks run in a copy of the submitter's `contextvars` context**, as a task created with `asyncio.create_task()` does. They used to inherit the context of whichever call happened to start the worker, so one request's context variables could leak into another's tasks. `SharedQueue` carries the producer thread's context across.
- **Blocking lifecycle calls from inside the queue raise `RuntimeError` instead of deadlocking.** `run()`, `join()`, `shutdown()` (without `force`), and `reset()` called from one of the queue's own tasks, hooks, or done-callbacks would wait for themselves forever. Use `cancel()` or `shutdown(force=True)` to stop a queue from inside; `await q.shutdown(force=True)` inside an `AsyncQueue` task now completes the shutdown.
- **Submissions are validated when they are made.** A non-callable task raises `TypeError` from `submit()` (it used to fail later inside a worker; `submit(None)` stopped a worker and hung the run). `opts=` must be a `TaskOptions`. Hooks (`on_start`, `on_complete`, `on_retry`) and done-callbacks must be plain functions: a coroutine function was called, never awaited, and silently did nothing. `group(fn)` without the inputs to map over raises a clear `TypeError`.
- **`AsyncQueue.submit()` from another thread raises `RuntimeError`** while the queue's loop is running, and points to `SharedQueue`. It was never thread-safe; it corrupted the queue silently or left the task waiting until the loop next woke up.
- `as_completed()` and `group.as_completed()` yield strictly in completion order (handles that finished between two wake-ups used to come out in arbitrary order) and cost one callback per handle. Handles that are already finished come out first, oldest completion first; `iter_completed()` does the same.
- `TaskOptions` and the queue constructors reject values that used to break a worker later: non-finite `timeout`, `delay`, `run_at`, `retry_delay`, `backoff`, and `rate`; a non-integer `retries`, `workers`, `size`, or `burst`; and a `priority` that is not a finite number.
- `AsyncQueue` calls `on_complete` before it signals that the queue is idle, as the thread and process queues do, so work the hook submits is part of the run.
- `ThreadQueue` runs `initializer` in the thread that executes tasks, so thread-local state it sets up (connections, sessions, clients) is visible to them. It runs again when an abandoned (timed-out or cancelled) attempt forces a fresh execution thread.
- `Checkpoint`:
  - Results recorded under a default namespace (the function's bare name) are tied to the callable that produced them: its code and its configuration. A different function with the same name — in another module or class — now runs its inputs instead of being handed the other's results. So do callables that share their code but are configured differently: bound methods of two objects (`prod.fetch` and `staging.fetch`), two instances of one callable class, two functions one factory makes (configured through a closure or default arguments, or picked from same-named definitions), two partials of one function, a classmethod called on two subclasses. The configuration is the object's attributes (or its `__getstate__()`, when your own class defines one), a closure's captured values and a decorated function's wrapped one, the default arguments of a function made inside another or of a lambda, or a partial's bound arguments; functions and methods found among them count with their own configuration, and a lambda, a function made by `exec` or a template engine, or one of several functions sharing a name counts by its code too. Your own classes (also when installed as a package) count by their attributes, less `functools.cached_property` values, and a logger by its name; types count with their module; a library object (such as a session or a client) counts by its attributes only when they are plain data, and resources (threads, locks, sockets, files, event loops, executors, weak references, random number generators), like a cookie jar, by type only. Each object, function, and dict, list, or set a callable holds is read when a checkpoint first meets it, so a restarted process that builds the same objects still resumes, a retry in the same process resumes even after their state changed as tasks ran, a later stage resumes after the stages before it were restored, and objects that refer to each other read the same in any order. A warning, given once per namespace and callable, names any callable whose results were passed over. Pass `namespace=` to share a namespace on purpose; that also keeps results across a rename or a move, and its results are not taken by a callable whose namespace was only defaulted to the same name. A subclass that overrides `lookup()` or `record()` keeps the 1.1 behaviour.
  - The store keeps one result per input and per callable that recorded it, so differently configured callables taking turns on the same inputs no longer replace each other's results. A store written by 1.1 is upgraded in place the first time 1.2 opens it, in one transaction that is safe when several processes open it together; its results keep resuming. A view on the old table does not stop the upgrade; a read-only store is used as it is, and an upgrade that fails for another reason is logged. `count()` counts one completion per input and per configuration, `lookup()` prefers a result recorded by hand, then the latest, and a result recorded by hand with `record()` wins over one a callable recorded earlier.
  - `key=` must not return `None` (every such input shared the key `"None"` and was restored with one value).
  - Checkpointing a lambda in `map()` needs `namespace=`; a lambda or a bare awaitable inside `group([...])` needs `key=`. Two different calls in one `group([...])` that would share a key (two bound methods of different objects, say) are refused instead of restoring each other's results.
  - A partial's bound arguments are part of its key: JSON values as they are, other values (a `Decimal`, a `Path`, a `date`, a dataclass of settings) by a `repr` made the same in every process — sets and dicts sorted, containers element by element, long ones by a digest — and objects whose `repr` is a memory address (a session, a client) by their type name.
  - A list input and a tuple input no longer share a key (`map()` passes a list as one argument but splats a tuple).
  - A store opened with `store_values=True` runs inputs again when they were recorded without a value, instead of restoring `None`.
  - New stores use an ordinary SQLite table instead of `WITHOUT ROWID`, which keeps lookups and counts fast when the stored values are large (a miss among 50,000 two-kilobyte values dropped from about 1.9 s to 0.03 s). A 1.1 file is rebuilt this way when it is upgraded (see above); one that cannot be upgraded is used as it is.
  - A store that cannot be written (closed before the queue finished, read-only, locked) is reported once with the reason and then by count, instead of one traceback per task. Opening a brand-new file from several processes at once retries instead of failing with `database is locked`.
- A bounded `AsyncQueue` admits a whole `map()` / `group()` or none of it; inputs restored from a checkpoint do not count against the bound.
- Tasks created by `map()` from dict entries are named after the function instead of `"partial"`.
- Generated group ids stay unique across `reset()`.
- Packaging: the build requires `setuptools>=77.0.3` (earlier versions reject the licence metadata this project uses); the `uvloop` extra requires `uvloop>=0.21` and is skipped on Windows, where uvloop does not exist; the source distribution includes `examples/` and `CHANGELOG.md`, so its tests can run.
- CI checks formatting and types, tests on Linux, Windows, and macOS with Python 3.13 and 3.14, measures coverage inside `ProcessQueue` subprocesses, and verifies the built wheel. The release workflow publishes only from a `v*` tag that matches the project version.
- The test suite has a 120 s per-test timeout, so a deadlock fails the build instead of hanging it.
- Examples: `examples/feature_gallery.py` tours the whole library, the Hacker News showcase resumes from a checkpoint, both run in the test suite, and the example pages include their code straight from `examples/`.
- Documentation: every page was checked against the source and corrected. New: an "Upgrading to 1.2" section in the installation guide, a troubleshooting section in "Choosing a Queue", and the complete public API in the README.
- Tests: the dev extra requires pytest 9.2, pytest-asyncio 1.5, and pytest-timeout 2.4. The suite runs in pytest's strict mode (unknown options and markers, duplicate parametrization ids, and passing xfails are errors) and with every warning raised as an error, so a leaked resource or a coroutine never awaited fails it. The workaround for the event loop that older pytest-asyncio releases left open is gone. Ruff's formatter leaves the Markdown samples as written.

### Fixed

- `asyncio.run()` no longer hangs on exit when an `AsyncQueue` with a task in flight was never shut down. A worker swallowed its own cancellation whenever the task it supervised was cancelled at the same moment.
- A task submitted while `run()` was stopping its workers no longer brings up workers the queue loses track of. On both engines those workers later took the stop signals meant for others, and the next `run()` or `shutdown()` hung.
- `shutdown(force=True)` called from a hook or done-callback on a worker thread no longer leaves that thread (and, for `ProcessQueue`, its subprocess) alive forever. Two hooks that stop their queue at the same moment no longer wait for each other, and `reset()` or a second `shutdown()` right afterwards waits for the worker that is still unwinding instead of failing with "cannot reset while workers are running".
- `start()`, `join()`, and `run()` on a sync queue wait for a stop that is in flight on another thread. A task submitted just as a finite `run()` was stopping its workers used to be left without a worker, and `join()` never returned.
- An `AsyncQueue` whose event loop was closed by hand with tasks still pending can be run again, shut down, cancelled, or reset; these used to fail with "Event loop is closed". A `run()` that was suspended on such a loop no longer makes every later `run()` fail with "run() is already in progress".
- `shutdown()` and `join()` awaited on a different event loop than the one an `AsyncQueue` is still running on raise a `RuntimeError` that says so, instead of failing with an unrelated asyncio error.
- `reset()` raises `RuntimeError` while a `shutdown()` is still in progress on another task or thread. It used to reopen the queue under the shutdown, and a task submitted in that gap was left pending forever once the shutdown closed the queue.
- `SharedQueue` and `AsyncQueue.cancel()` recognise the loop's thread by asking the loop, so a submission from the loop's thread no longer deadlocks when the same loop object is later run from another thread.
- A second `asyncio.run()` on an `AsyncQueue` no longer crashes its workers with "is bound to a different event loop" and hangs.
- `AsyncQueue`: a done-callback or `on_complete` hook that cancels another task no longer raises `KeyError` out of a run timeout, a `fail_first` abort, a forced shutdown, or `reset()` (which left `run()` hung or the queue half shut down).
- `AsyncQueue.run()` and `join()` wait for work submitted by an `on_complete` hook, or by a coroutine that was awaiting the last handle. They used to return, and a delayed follow-up was then left pending with no worker to run it; a run timeout did not cover such work either.
- An exception whose `__str__` raises no longer kills the worker and leaves its task without a result (both engines). Workers now survive any error that escapes a task's own handling.
- `ProcessQueue`: a task exception that could not be rebuilt in the parent process (a custom `__init__` signature is enough; `ExecutionError` was one) is delivered as a `RuntimeError` naming the original, instead of "worker process died" after a two-second stall and the loss of a healthy subprocess.
- `ProcessQueue`: an interrupt that arrives after its attempt has finished can no longer kill the next task on that subprocess. Cancelling a task during its retry delay no longer hands the next task to a subprocess that is being terminated.
- `ProcessQueue`: a subprocess that exits before receiving its task (a failed `initializer`, say) reports its real error instead of a broken pipe. Pipes are closed if worker start-up fails.
- `AsyncQueue.cancel()` keeps a reference to the shutdown task it starts, so it cannot be garbage-collected half-way.
- A worker thread that the interpreter refuses to start is no longer counted as running.
- `AsyncQueue` no longer hangs `run()` when a task is cancelled before its runner takes its first step (`fail_first` with several workers, or `handle.cancel()` right after dequeue).
- A run timeout no longer hangs when a delayed `must_complete` task is still waiting on an auto-scaled queue with no live workers.
- `TaskOptions` rejects a `priority` that is not a finite number; `priority="high"` used to leave the task half-admitted and crash the worker.
- `ThreadQueue` rejects objects whose `__call__` is `async def`; `AsyncQueue` awaits them directly instead of calling them on a thread first.
- Cancelling many far-future scheduled tasks on a sync queue no longer keeps their heap entries until they come due.
- `group([(fn, *args), ...])` validates every entry before submitting any.
- Invalid `mode`, `fail_policy`, or `on_timeout` values and per-run overrides are rejected up front instead of hanging or crashing a run.
- Task-raised `BaseException`s are recorded as failures instead of ending the worker with the queue permanently non-idle.
- Queue accounting is published before done-callbacks run, so a callback sees the completed result and can submit follow-up work to a bounded queue.
- `ThreadQueue.cancel()` is safe from the task's own execution thread, and a reentrant submission to a full sync queue raises `QueueFullError` instead of deadlocking.
- `AsyncQueue.reset()` recreates its loop-bound primitives.
- Bare awaitables removed before execution are closed or cancelled; positional arguments passed with one are rejected.
- `SharedQueue` refuses a submission to a closed queue on the calling thread, detects a stopped loop while a foreign thread waits for admission, and returns a concurrently completed submission instead of raising a polling timeout.
- `Checkpoint` closes its SQLite connection if configuring it fails.
- `TaskResult.duration` checks `started_at is None` instead of relying on truthiness.

### Performance

- `as_completed()` is linear: 10,000 handles finishing one at a time took about 80 s and now take about 0.6 s.
- Cancelling queued tasks is O(1) per task on every queue: `group.cancel()` over 5,000 queued tasks dropped from tens of seconds to under 0.1 s.
- `ThreadQueue` reuses one execution thread per worker instead of starting a thread for every attempt.
- Awaited `TaskHandle`s are resolved directly when the task finishes on the waiter's own loop, and a task without a timeout is awaited without a timeout scope.
- The sync engine wakes the thread blocked in `run()` only when the queue goes idle or a bounded queue frees a slot. A sync handle builds its condition variable only if something waits on it.
- Task ids are generated without building a `UUID` object, and `map()` validates a repeated callable once.
- `Checkpoint` batch lookups de-duplicate keys, and large stored values no longer slow lookups down (see **Changed**).

### Compatibility

- No public name was removed or renamed.
- `run()` summaries now include tasks that finished before `run()` was called (see **Changed**). Code that counted on an empty summary after cancelling or awaiting everything beforehand will see those results.
- A `map()` or `group()` that fails part-way now cancels the tasks it had already admitted; they show up as cancelled in `queue.results` and the next run summary.
- Calling `run()`, `join()`, `shutdown()`, or `reset()` from inside a queue's own task, hook, or callback raises `RuntimeError`. Such calls could only deadlock before.
- A non-callable task, a non-`TaskOptions` `opts=`, a coroutine-function hook or done-callback, a non-finite duration, and a non-integer `retries` / `workers` / `size` / `burst` now raise when given.
- `AsyncQueue.submit()` from a thread other than the loop's raises `RuntimeError` while the loop is running; this includes a sync task (which runs on a worker thread) submitting to its own `AsyncQueue`. Use `SharedQueue` for cross-thread submission.
- `AsyncQueue` tasks see the context variables of the code that submitted them.
- A `ProcessQueue` per-task `timeout` no longer bounds subprocess start-up or the `initializer`; use `run(timeout=...)` to bound a whole run.
- `ThreadQueue`'s `initializer` runs in each task-executing thread, and again after an abandoned attempt.
- Checkpoints: inputs recorded by 1.1.x under a `partial`-derived default (namespace `"partial"`, or a heterogeneous group key built from a partial) and checkpointed **list** inputs no longer match, so they run once more; `key=` returning `None`, a lambda without `namespace=` / `key=`, and a bare awaitable without `key=` now raise. Checkpoints of plain functions over tuple, scalar, and dict inputs are unaffected. From 1.2 on, a function that relies on the default namespace and is then moved to another module runs its inputs once more; give it a `namespace=` to pin it. Under a default namespace, a bound method, callable object, closure, or partial whose configuration includes something that changes from run to run (a timestamp, a token, a random id) is not restored after a restart; a warning says so, and `namespace=` (or leaving the attribute out of `__getstate__()`) restores the 1.1 behaviour. A store opened by 1.2 is upgraded to one row per input and per callable; 1.1 can still read it afterwards, but where several configurations recorded an input it may restore any of their results.
- Building from source needs `setuptools>=77.0.3`.

---

## [1.1.0] — 2026-07-26

### Added

- **`Checkpoint`** — completion tracking keyed by input, for resumable fan-out. `map()`, `group()`, `amap()`, `tmap()`, and `pmap()` accept `checkpoint=`, `key=`, and `namespace=`; inputs already recorded are not submitted, returning finished handles that carry the stored value, so results still line up 1:1 with the input. Backed by a single SQLite file in WAL mode, so completions survive a hard process kill. Only successes are recorded, so failed and cancelled tasks run again on the next pass. This is completion tracking, not a durable task queue: the callable is never persisted.
- `Checkpoint` is exported from the package root; the `Hit` record it returns stays in `osiiso.checkpoint` to keep the top-level namespace clean.
- Resumable fetches in the Hacker News showcase, a checkpoint section in the feature gallery, and `--checkpoint` / `--no-checkpoint` / `--reset-checkpoint` flags on the showcase CLI.
- Documentation: a "Resumable Runs" guide and a `Checkpoint` API reference page.
- Public README refresh with banner artwork, badges, queue examples, development workflow, and API overview.
- Community documentation for contributing, security reporting, support, and project conduct.
- GitHub issue templates and pull request template.

### Changed

- Completed the Google-style docstrings across the package — `Args`, `Returns`, and `Raises` sections are now filled in on public methods, module-level helpers, and dunder methods. No behaviour changes.

### Compatibility

- Backward compatible with 1.0.x. `checkpoint`, `key`, and `namespace` are keyword-only and default to `None`; the code paths taken without them are unchanged. In 1.0.x those names raised `TypeError: Unknown task option(s): ...`, so no working call can break. `sqlite3` is imported lazily inside `Checkpoint`, so `import osiiso` still succeeds without it.

---

## [1.0.1] — 2026-07-13

Released to PyPI but not previously recorded here.

### Added

- **`SharedQueue`** — an `AsyncQueue` subclass with a thread-safe submission plane. Execution still happens on the single event loop the queue is bound to; only submission changes. `submit()`, `map()`, and `group()` calls from foreign threads are marshaled onto the loop with `call_soon_threadsafe` and block for one round-trip, so they return a fully registered `TaskHandle` and raise `ClosedError` / `QueueFullError` at the call site exactly as they do on the loop thread. Intended for a long-lived queue serving one event loop while plain threads produce work.
- `SharedQueue` is exported from the package root, with a reference page in the docs.

### Fixed

- Repaired mojibake in four error messages, where a UTF-8 em dash had been written as `â€”` (`ThreadQueue._validate_fn`, `AsyncQueue.reset`, `AsyncQueue._enqueue`, and the sync queue's `reset`).

---

## [1.0.0] — 2026-07-11

Core rewrite around a shared engine. Breaking release.

### Added

- **Rate limiting** on every queue: `rate=` (attempts/second) and `burst=`, implemented as a thread-safe GCRA token bucket.
- **Persistent process pool**: `ProcessQueue` workers now keep a subprocess alive and ship tasks over a pipe instead of spawning one process per task. Worker crashes are reported as task failures and the pool respawns automatically.
- `initializer` / `initargs` on `ThreadQueue` (runs in each worker thread) and `ProcessQueue` (runs inside each subprocess).
- `handle.add_done_callback(fn)` on both handle flavours.
- Completion-order iteration: `osiiso.as_completed(handles)` (async) and `osiiso.iter_completed(handles, timeout=None)` (blocking), plus `group.as_completed()` on both group types.
- One-shot helpers `osiiso.amap()`, `osiiso.tmap()`, and `osiiso.pmap()` — build a queue, run it, and return values in input order (raising `ExecutionError` on failure or cancellation).
- `TaskOptions.metadata` — arbitrary user data carried onto the handle and the `TaskResult`.
- `QueueFullError`, raised by `AsyncQueue.submit()` when a bounded queue is full; sync queues now block on `submit()` for natural backpressure (previously an internal `queue.Full` escaped).
- `stats` now reports a `scheduled` count.
- `RunSummary.raise_for_errors(include_cancelled=True)` option; `group.values()` uses it so returned tuples always align with inputs.

### Changed (breaking)

- `on_exit=` is now `on_timeout=` with values `"complete"` (was `"complete_priority"`) and `"cancel"`; it applies only to run timeouts.
- The `poll=` parameter is gone: thread and process execution are now fully event-driven (completion events and `multiprocessing.connection.wait`), so cancellation and timeouts take effect immediately instead of on a 50 ms poll.
- Detached tasks (`detached=True`) still run and are awaited by `run()`, but their results are now genuinely excluded from the `RunSummary` (previously the flag was informational only). Observe them via their handles or `queue.results`.
- `fail_policy="fail_first"` no longer cancels `must_complete` tasks.
- `size=` now bounds *outstanding* tasks (queued + scheduled + running) rather than the internal queue length.
- `AsyncQueue.as_completed` static method moved to module-level `osiiso.as_completed`.
- `ExecutionError` messages now distinguish failed from cancelled counts.
- `group.values()` raises `ExecutionError` when tasks were cancelled, not only when they failed.
- `osiiso.run()` uses `asyncio.run(..., loop_factory=uvloop.new_event_loop)` instead of mutating the global event-loop policy.
- `ProcessQueue` follows standard multiprocessing spawn semantics: script entry points must be guarded with `if __name__ == "__main__":`, and in exchange callables defined in `__main__` now work (the previous `__spec__` patching hack is gone).
- Pool subprocesses are daemonic; task code must not spawn multiprocessing children of its own.
- `reset()` now cancels anything still pending and refuses to run while workers are alive.
- `osiiso.items` module removed; callable validation happens at submit time.

### Fixed

- **Graceful `AsyncQueue` shutdown skipped pending tasks**: `shutdown(force=False)` (and `__aexit__`) set the stop flag before draining, so queued tasks were recorded as "skipped during shutdown" instead of executed. All queues now drain outstanding work — including scheduled tasks — before stopping workers.
- Delayed tasks (`delay=` / `run_at=`) no longer occupy a worker while waiting: they are armed on loop timers (`AsyncQueue`) or a scheduler thread (sync queues), so ready tasks are never starved behind a scheduled one, and priority ordering applies from the moment a task becomes due.
- Run-completion tracking is based on an outstanding-task counter instead of `queue.join()`, closing gaps where scheduled-but-unqueued tasks could be missed.
- Large subprocess results can no longer deadlock the parent (results stream over a dedicated pipe that is read promptly).
- A worker cancelled from outside now cancels its in-flight task instead of leaking it.
- Retrying a bare awaitable is rejected at submit time (a spent coroutine cannot be re-awaited).

---

## [0.0.1] — 2026-05-11

Initial release.

### Added

- **`AsyncQueue`** — asyncio-based task execution with priorities, retries, scheduling, timeouts, groups, handles, hooks, and structured summaries.
- **`ThreadQueue`** — blocking synchronous work with the same queue shape as the async backend.
- **`ProcessQueue`** — CPU-heavy work in subprocesses with full feature parity.
- **`TaskOptions`** — immutable, reusable configuration for task submission.
- **`TaskHandle`** and **`SyncTaskHandle`** — for waiting, cancellation, status inspection, and result access.
- **`TaskGroup`** and **`SyncTaskGroup`** — named batches of submitted work.
- **`TaskResult`** and **`RunSummary`** — structured result reporting with grouping, filtering, and display.
- **`osiiso.run()`** — convenience runner with optional `uvloop` integration.
- `py.typed` marker for static type checkers.
- MkDocs documentation and runnable examples, including the feature gallery.
- Hacker News showcase demonstrating all three queue backends.

### Notes

- The package targets Python 3.13 and newer.
- Runtime dependencies are intentionally empty; optional extras are available for docs, development, and `uvloop`.
