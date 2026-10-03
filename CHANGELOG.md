# Changelog

All notable changes to this project are documented in this file.

This project follows semantic versioning where practical:

- **Major** versions may include breaking API changes.
- **Minor** versions add backward-compatible features.
- **Patch** versions fix bugs, tighten documentation, or improve internals.

---

## [Unreleased]

### Fixed

- `AsyncQueue` no longer hangs `run()` when a task is cancelled before its runner takes its first step. This affected `fail_policy="fail_first"` with two or more workers (a failure aborted sibling tasks started in the same loop iteration) and `handle.cancel()` issued right after a worker dequeued the task.
- A run timeout no longer hangs when a delayed `must_complete` task is still waiting on an auto-scaled queue with no live workers. Both engines refused to spawn workers while halted, so the released task was never picked up.
- `ThreadQueue` now runs `initializer` in the thread that executes tasks, so thread-local state it sets up (connections, sessions, clients) is visible to them. Previously it ran on the worker thread while every task ran on a separate per-attempt thread, so that state never reached any task.
- `ProcessQueue` no longer hands the next task to a subprocess that is being terminated. Cancelling a task during its retry delay used to kill the idle subprocess, and the next task on that worker could fail with `worker process died`.
- Tasks created by `map()` from dict entries are named after the function instead of `"partial"`. Default checkpoint namespaces also look through `functools.partial`.
- A checkpointed heterogeneous `group()` includes a partial's bound arguments in its default key, so two differently configured partials of one function no longer restore each other's results. A bound value that is not JSON-encodable (a session, a client, or a dict whose keys cannot be sorted, such as `{1: "a", "b": 2}`) is keyed by its type, so a new instance after a restart still resumes.
- `TaskOptions` rejects a `priority` that is not a finite number (`TypeError` for non-numbers and `bool`, `ValueError` for NaN and infinity). A value such as `priority="high"` used to be accepted, leave the task half-admitted, and crash the worker on its next dequeue, so `run()` never returned.
- A checkpointed list input and tuple input no longer share a key. `map()` passes a list as one argument but splats a tuple, so a list input could be "restored" with a tuple input's result. List keys now carry a `list:` prefix.
- Checkpointing a lambda without `namespace=` raises `ValueError` instead of filing every lambda under the shared `<lambda>` namespace, where they would restore each other's results.
- A bounded `AsyncQueue` admits a whole `map()` / `group()` or none of it. An overflowing batch raises `QueueFullError` before anything is submitted; previously the tasks that fitted were admitted and their handles lost. Checkpoint-restored inputs do not count against the bound.
- `ThreadQueue` rejects objects whose `__call__` is `async def`; such a task used to "succeed" with an un-awaited coroutine as its value. `AsyncQueue` now awaits them directly instead of calling them on a thread first.
- Generated group ids stay unique across `reset()` instead of restarting at `group-0`.
- Cancelling many far-future scheduled tasks on a sync queue no longer keeps all their heap entries until they come due: the heap is rebuilt once withdrawn entries outnumber live ones.
- `Checkpoint` closes its SQLite connection if configuring it fails.
- `SharedQueue` refuses a submission to a closed queue on the calling thread, without a loop round-trip.
- Fixed a race in `test_cancel_from_own_task_does_not_deadlock` that failed about one run in thirteen.
- `group([(fn, *args), ...])` validates every entry before submitting any, so a malformed entry no longer leaves the earlier ones queued.
- A `ProcessQueue` subprocess that exits before receiving its task (for example, a failed `initializer`) reports its real error instead of a broken-pipe error.
- `TaskResult.duration` checks `started_at is None` instead of relying on truthiness.
- Validate queue policies and per-run overrides up front, preventing invalid `mode`, `fail_policy`, or `on_timeout` values from hanging or crashing a run.
- Record task-raised `BaseException` outcomes instead of letting a worker exit with the queue permanently non-idle.
- Publish queue accounting before done callbacks. Callbacks now observe the completed result and can submit follow-up work to bounded queues without deadlocking or letting `run()` return early.
- Make `ThreadQueue.cancel()` safe when called from the task's execution thread, and fail reentrant submissions to a full sync queue explicitly with `QueueFullError`.
- Recreate loop-bound asyncio primitives during `AsyncQueue.reset()`, allowing a reset queue to be reused on another event loop.
- Close or cancel bare awaitables removed before execution and reject positional arguments that would otherwise be silently ignored.
- Detect a stopped `SharedQueue` loop while a foreign thread is waiting for admission, and return a concurrently completed submission instead of spuriously raising a polling timeout.
- Close multiprocessing pipes if worker startup fails.

### Performance

- Cancelling queued tasks is O(1) per task on every queue. Both engines keep a registry of waiting tasks and skip withdrawn entries lazily instead of draining and rebuilding the ready queue on each cancel. `group.cancel()` over 5,000 queued tasks dropped from about 69 s (`ThreadQueue`) and 47 s (`AsyncQueue`) to under 0.1 s.
- `ThreadQueue` reuses one execution thread per worker instead of starting a thread for every attempt. Tiny tasks cost about 36 µs instead of 132 µs on a single worker.
- Awaited `TaskHandle`s are resolved directly when the task finishes on the waiter's own loop, avoiding a `call_soon_threadsafe` self-pipe write per task. Awaiting 20,000 handles individually is about 1.9× faster.
- The sync engine wakes the thread blocked in `run()` only when the queue goes idle, or when a bounded queue frees a slot, instead of after every completion.
- `resolve_opts` returns immediately when there are no overrides, the common case for `submit()` and bound tasks.

### Changed

- `RunSummary.from_results()` no longer requires `run_start` or `timed_out`, so you can summarise a list of results you already hold (such as `queue.results`). Without `run_start`, `duration` is the span of the results, from the earliest `created_at` to the latest `finished_at`. `timed_out` defaults to `False`.
- `submit()`, `map()`, `group()`, and `@q.task()` are statically typed per queue: `AsyncQueue.submit()` returns `TaskHandle`, `ThreadQueue.group()` returns `SyncTaskGroup`, and so on. `start()`, `__enter__`, and `__aenter__` return `Self`, and groups are typed by their handle type.
- Internals consolidated. Configuration, validation, and shared bookkeeping live in one `_QueueBase`. `ThreadQueue` inherits its constructor. `SharedQueue` overrides two small hooks instead of re-declaring `map()` and `group()`. Handle construction and fan-out planning each have a single implementation.
- CI checks formatting (`ruff format --check`) and tests on Linux, Windows, and macOS with Python 3.13 and 3.14. The package declares Python 3.14 support.
- The codebase walkthrough (`docs/internals.md`) describes the new engine design, documents `SharedQueue`, and corrects the module graph and the export count.
- `SharedQueue.map()` and `group()` now expose the full checkpoint signature in their inline typing information.
- Checkpoint batch lookups de-duplicate keys before querying SQLite.
- Constructor and lifecycle callback failures are contained consistently, including `BaseException` subclasses.
- Registered the internals guide in the documentation navigation and refreshed stale development details.
- Added mypy configuration, CI type checking, and an 85% coverage floor.
- The test suite has a 120 s per-test timeout (`pytest-timeout`, a new dev dependency), so a deadlock regression fails the build instead of hanging CI (on Windows the plugin ends the run at the first timeout). 33 regression tests cover the review findings, and the burst-rate test now distinguishes a working burst from a missing one by seconds rather than milliseconds.
- Documentation: `SharedQueue` warns against blocking its loop on a producer thread (the one deadlock its design cannot detect); `ProcessQueue` explains that its pool lives for one run; `AsyncQueue` explains that sync callables share the loop's default executor and that results accumulate across runs; `ThreadQueue` notes that an abandoned callable keeps its thread; `as_completed()` and the `TaskGroup` methods show how to bound them with `asyncio.timeout()`, since they take no `timeout` argument; free-threaded builds are documented as untested; and `docs/internals.md` corrects two wrong statements (checkpoint keys for tuples and lists, and the `CancelledError` classes).
- Added `docs/review-guide.md`, a verifiable guide for reviewing the library line by line. It is kept in the repository and left off the published site.
- Examples brought up to date. `examples/feature_gallery.py` is now a tour of the whole library: every queue including `SharedQueue`, `fail_first` and run-timeout policies, bounded queues and rate limits, `detached` and `metadata`, `run_at`, `iter_completed`, a ThreadQueue `initializer` whose thread-local state reaches tasks, a ProcessQueue timeout stopping a tight loop, the `amap`/`tmap`/`pmap` shortcuts, and resumable fan-out. The Hacker News showcase rate-limits the live API, reads every result off its group (its rankings used to be filtered out of `summary.values`, which is in completion order and mixes every task of the run), serves several runs from one queue without `reset()`, and uses typed hooks. `examples/run_example.py` now runs as `python -m examples.run_example`.
- The example pages include their code straight from `examples/` (with `pymdownx.snippets` set to fail the build on a missing file), `tests/test_examples.py` runs both examples end to end, and mypy now type-checks `examples/` too.

### Compatibility

- No public API was removed or renamed.
- `ThreadQueue`'s `initializer` now runs in each task-executing thread rather than in the coordinating worker thread, and runs again when an abandoned (timed-out or cancelled) attempt forces a fresh execution thread. It still runs once per worker at startup, and a failure still aborts the queue.
- Checkpoints written by 1.1.x under a `partial`-derived default (namespace `"partial"`, or a heterogeneous group key built from a partial) no longer match, so those inputs run once more. Checkpoints for plain functions are unaffected.
- Tasks created from dict entries by `map()` report the function's name instead of `"partial"`.
- `priority` must now be a finite `int` or `float`. Anything else raises when the options are built.
- Checkpointed **list** inputs recorded by 1.1.x no longer match (their keys gained a `list:` prefix), so they run once more. Tuple, scalar, and dict inputs are unaffected.
- Checkpointing a lambda requires `namespace=`.
- A bounded `AsyncQueue` refuses an overflowing `map()` / `group()` whole, instead of admitting part of it.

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
