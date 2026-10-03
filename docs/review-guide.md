# osiiso Code Review Guide

This guide takes a reviewer who did not write osiiso through **every module, class, function, and
invariant** in the library. By the end you should be able to explain why each part exists, how it
behaves under concurrency, what the tests prove about it, and what they do not.

The guide asks for evidence throughout, not just reading. Each claim below comes with a way to check
it yourself: a line of code to confirm, a script to run with its expected output, or a guard to
break so you can watch the test suite catch it (or fail to). If the code disagrees with this guide,
that is a finding.

---

## 0. How to use this guide

### 0.1 Who this is for

You are comfortable with Python's `threading`, `asyncio`, and `multiprocessing`, and with reading a
test suite critically. You do not need to have used osiiso. Section 2 gives you the mental model;
`docs/internals.md` is the author's narrative walkthrough and pairs well with this guide. Treat it
as a claim to verify, not as ground truth: the first pass of this review found two wrong statements
in it (R-05 and R-21), which have since been corrected.

### 0.2 The four kinds of evidence

| Kind | ID format | What you do | What counts as done |
|---|---|---|---|
| **Check** | `C-AQ.12` | Read the code at the named symbol and confirm the stated property. | You can point at the lines that make it true, and you tick the box. |
| **Question** | `Q-AQ.1` | Answer in writing *before* opening the answer key (Appendix B). | Your answer matches. If it does not, find out whether you or the code is wrong. |
| **Probe** | `P4` | Run a self-contained script and compare its output with the expected output. | Every line matches. Mismatches are findings (or a stale guide; record which). |
| **Drill** | `M02` | Break one guard in a *copy* of the code and run the suite. | The outcome matches §7: the named tests fail, the suite hangs where predicted, or nothing fails and the gap is recorded. |

Drills are the strongest evidence here: a green suite shows the code works today, while a drill
shows whether the suite would notice if it stopped working. Of the thirty drills, three are
deliberately **not** caught by any test (two redundant guards and one pure optimisation), and §7
explains each one.

### 0.3 Snapshot this guide was verified against

- Code: the working tree of `master` at commit `463e383` plus the uncommitted engine rework and
  review fixes recorded under `[Unreleased]` in `CHANGELOG.md`, as of 2026-09-26.
- Platform: Windows 11, CPython 3.13.8 (the project venv) and CPython 3.14.0.
- Every probe output, drill outcome, coverage figure, and test count quoted here was produced on
  that snapshot. Line numbers refer to it too; **symbol names are the stable reference**. If the code
  has moved on, re-run the probes before trusting any number.

### 0.4 Suggested order and effort

The modules are reviewed leaf-first, so each one only depends on things you have already reviewed.

| Day | Sections | Why this order |
|---|---|---|
| 1 (morning) | §1 setup, §2 orientation, §3.1–3.3 (`exceptions`, `options`, `result`) | Pure data; builds the vocabulary. |
| 1 (afternoon) | §3.4–3.6 (`handle`, `group`, `checkpoint`) | The concurrency-sensitive leaves. |
| 2 | §3.7–3.9 (`core`, `asyncqueue`, `sharedqueue`) | The submission plane and the asyncio engine. |
| 3 (morning) | §3.10–3.15 (`sync`, `threadqueue`, `processqueue`, `shortcuts`, `loop`, `__init__`) | The thread engine and its two backends. |
| 3 (afternoon) | §4 cross-cutting, §5 tests, §6 tooling, §7 drills, §8 risks | Whole-system properties and sign-off. |

Allow roughly 2.5 working days for the full review; a focused pass on a single module takes an hour
or two.

### 0.5 Rules of engagement

1. **Never run a drill in your working tree.** Appendix C has a runner that copies `src/` and `tests/`
   into a scratch directory and mutates the copy.
2. **Record everything in Appendix A**, the sign-off sheet. A box you ticked without evidence is
   worse than an empty one.
3. **Classify findings** as *Blocker* (wrong results, hangs, data loss), *Major* (a contract broken in a
   reachable edge case), *Minor* (robustness, clarity), or *Nit*. §8 uses the same scale.
4. **Save probes outside the repository** (for example `../osiiso-review/`) and run them with the
   project's interpreter.

---

## 1. Setup and baseline

Everything below assumes the repository root as the working directory. On Windows use
`.venv\Scripts\python`; on macOS/Linux use `.venv/bin/python`. The guide writes `python` for short.

```bash
uv sync --extra dev --extra docs     # uv sync is exact: name every extra you need, or it removes the rest
```

!!! note "Slow networks"
    `uv` gives up on downloads after 30 s by default. If a sync times out, set
    `UV_HTTP_TIMEOUT=120` and retry.

### 1.1 Baseline checks: all of these must pass before you start

| Command | Expected on the snapshot |
|---|---|
| `python -m pytest -q` | `450 passed` in roughly 50 s on the reference machine (process-queue tests dominate on Windows because of `spawn`). Every test has a 120 s timeout. |
| `python -m ruff check .` | `All checks passed!` |
| `python -m ruff format --check .` | `37 files already formatted` |
| `python -m mypy` | `Success: no issues found in 15 source files` |
| `python -m coverage run -m pytest -q && python -m coverage report` | `TOTAL … 92%` (per-file table in §5.2) |
| `python -m mkdocs build --strict` | builds without warnings |
| `python examples/feature_gallery.py` | exits 0; ends with `Re-ran 2 of 6; the rest were restored from the checkpoint` |
| `python -m examples.hackernews_showcase --database <tmp>/hn.sqlite3 --checkpoint <tmp>/cp.sqlite` | exits 0 using offline fixtures; prints `SQLite counts: {'items': 6, 'users': 5, 'metrics': 1}` |

Optional, but recommended because CI runs it: repeat the test suite on Python 3.14.

```bash
uv python install 3.14
uv venv --python 3.14 ../osiiso-review/venv314
uv pip install --python ../osiiso-review/venv314/<Scripts|bin>/python -e . pytest pytest-asyncio
../osiiso-review/venv314/<Scripts|bin>/python -m pytest -q -W error::DeprecationWarning   # 450 passed
```

!!! tip "Windows consoles"
    Several messages contain an em dash (`—`). A cp1252 console prints it as `�`. Set
    `PYTHONIOENCODING=utf-8` if you want to compare probe output character for character.

---

## 2. Orientation

### 2.1 What osiiso is

osiiso is one task-queue API implemented on three execution backends: coroutines on an asyncio loop
(`AsyncQueue`), worker threads (`ThreadQueue`), and a pool of persistent subprocesses
(`ProcessQueue`). `SharedQueue` is `AsyncQueue` with a thread-safe submission plane. Every queue
supports priorities, per-attempt timeouts, retries with backoff, delayed and scheduled start, a
queue-wide rate limit, `fail_first` / `continue` failure policies, `must_complete` tasks that survive
aborts, groups, and resumable fan-out through a SQLite `Checkpoint`. There are no runtime
dependencies, and it requires Python 3.13 or newer.

### 2.2 The public surface (22 names)

Verify: `python -c "import osiiso; print(len(osiiso.__all__), all(hasattr(osiiso, n) for n in osiiso.__all__))"`
prints `22 True`.

| Kind | Names | Defined in |
|---|---|---|
| Queues | `AsyncQueue`, `SharedQueue`, `ThreadQueue`, `ProcessQueue` | `asyncqueue`, `sharedqueue`, `threadqueue`, `processqueue` |
| Handles | `TaskHandle`, `SyncTaskHandle` | `handle` |
| Groups and completion order | `TaskGroup`, `SyncTaskGroup`, `as_completed`, `iter_completed` | `group` |
| Value types | `TaskOptions`, `TaskResult`, `RunSummary` | `options`, `result` |
| Resumable fan-out | `Checkpoint` | `checkpoint` |
| Exceptions | `OsiisoError`, `ClosedError`, `QueueFullError`, `ExecutionError` | `exceptions` |
| Helpers | `run`, `amap`, `tmap`, `pmap` | `loop`, `shortcuts` |

`BoundTask` (returned by `@q.task()`), `Hit` (returned by `Checkpoint.lookup`), and the `TaskState` /
`TaskStatus` literals are reachable but deliberately not exported.

### 2.3 Module map

| § | Module | Lines | Role | Depends on (inside the package) |
|---|---|---|---|---|
| 3.1 | [`exceptions.py`](../src/osiiso/exceptions.py) | 50 | Exception hierarchy | — (`result` for type checking only) |
| 3.2 | [`options.py`](../src/osiiso/options.py) | 119 | `TaskOptions`, `resolve_opts` | — |
| 3.3 | [`result.py`](../src/osiiso/result.py) | 228 | `TaskResult`, `RunSummary`, `make_result` | `exceptions` |
| 3.4 | [`handle.py`](../src/osiiso/handle.py) | 329 | Handle flavours; the finish protocol | `result` |
| 3.5 | [`group.py`](../src/osiiso/group.py) | 162 | Groups; completion-order iteration | `handle`, `result` |
| 3.6 | [`checkpoint.py`](../src/osiiso/checkpoint.py) | 321 | SQLite completion store | — |
| 3.7 | [`core.py`](../src/osiiso/core.py) | 782 | Submission plane, shared queue base, helpers | all of the above |
| 3.8 | [`asyncqueue.py`](../src/osiiso/asyncqueue.py) | 573 | The asyncio engine | `core`, `group`, `handle`, `options`, `result`, `exceptions` |
| 3.9 | [`sharedqueue.py`](../src/osiiso/sharedqueue.py) | 108 | Cross-thread submission | `asyncqueue` |
| 3.10 | [`sync.py`](../src/osiiso/sync.py) | 654 | The thread-coordinated engine | `core`, `group`, `handle`, `options`, `result`, `exceptions` |
| 3.11 | [`threadqueue.py`](../src/osiiso/threadqueue.py) | 244 | Thread backend: reusable execution threads | `sync`, `core` |
| 3.12 | [`processqueue.py`](../src/osiiso/processqueue.py) | 384 | Process backend: persistent subprocess pool | `sync`, `core` |
| 3.13 | [`shortcuts.py`](../src/osiiso/shortcuts.py) | 108 | `amap` / `tmap` / `pmap` | the three queues, `checkpoint` |
| 3.14 | [`loop.py`](../src/osiiso/loop.py) | 56 | `run()`, using uvloop when available | — |
| 3.15 | [`__init__.py`](../src/osiiso/__init__.py) | 62 | Public exports | everything |

Total: 4,180 lines, about half of them docstrings.

### 2.4 Class hierarchy

```mermaid
classDiagram
    class _SubmitPlane~H, G~ {
        submit() map() group() task()
        _enqueue()* _cancel_task()* _batch()
    }
    class _QueueBase~H, G~ {
        config, _waiting, _results, flags
        _target_workers() _backlog()*
    }
    _SubmitPlane <|-- _QueueBase
    _QueueBase <|-- AsyncQueue : H=TaskHandle, G=TaskGroup
    AsyncQueue <|-- SharedQueue
    _QueueBase <|-- _SyncQueue : H=SyncTaskHandle, G=SyncTaskGroup
    _SyncQueue <|-- ThreadQueue
    _SyncQueue <|-- ProcessQueue
    _BaseHandle <|-- TaskHandle
    _BaseHandle <|-- SyncTaskHandle
    _GroupBase~H~ <|-- TaskGroup
    _GroupBase~H~ <|-- SyncTaskGroup
```

A backend answers only one question: *how do I run one attempt of one task, and how do I interrupt
it?* For `_SyncQueue` that is the `_execute` hook. Submission, scheduling, retries, rate limiting,
policies, and lifecycle are shared.

### 2.5 Life of a task

1. `submit(fn, *args, **option_overrides)` calls `resolve_opts`, then `_enqueue`, which builds a
   `_Task` and its handle through `_new_task` → `_make_handle`, increments `_outstanding`, registers
   the task in `_waiting`, and either queues it in `_ready` or schedules it (a loop timer, the
   dormant map, or the timer thread's heap).
2. A worker pops the task from `_ready` and **claims** it by removing it from `_waiting`. If the task
   is no longer there, it was cancelled while queued and the entry is skipped.
3. The attempt loop (`_attempts`) applies the rate gate, runs one attempt with the per-attempt
   timeout, retries with backoff, and always ends in exactly one `_record(handle, result)`.
4. `_record` stores the result on the handle, appends it to `_results`, decrements `_outstanding`,
   applies `fail_first`, runs done-callbacks, and signals idle.
5. `run()` waits for idle (or for a timeout), stops the workers, and summarises the results produced
   during this run into a `RunSummary`.

### 2.6 The invariants: your yardstick for every module

Every check in §3 ultimately protects one of these. Learn them first.

| ID | Invariant | Enforced in | Guarded by (tests the drills proved) |
|---|---|---|---|
| **I1** | **`_waiting` is the source of truth.** An unfinished task is either *waiting* (in `_waiting`) or *active* (`_runners` / `_active`). The physical containers (`_ready`, `_later`, `_timers`, `_dormant`) may hold stale entries, and anything that pops them must skip ids no longer in `_waiting`. | `AsyncQueue._worker`, `_SyncQueue._claim`, `_SyncQueue._timer_loop`, both `_purge_ready` | M05, M06 (`test_cancelled_while_queued_never_runs_its_body`, both engines). M07 is a redundant guard: `_claim` catches what the timer loop lets through |
| **I2** | **Exactly one result per task.** Every terminal path goes through `_record`, and a second store is a no-op because `_store_result` returns `None`. | `_BaseHandle._store_result` | Indirectly, by every lifecycle test |
| **I3** | **Accounting before callbacks; idle after them.** Done-callbacks see the completed result and the decremented counter, and idle is signalled only after they return, so work they submit is waited for. | both `_record` methods | M14 (`test_join_waits_for_work_submitted_by_a_done_callback`), M08 (`test_blocked_producer_wakes_when_one_slot_frees`) |
| **I4** | **No user code under the queue lock** (sync engine): task bodies, hooks, callbacks, and `ctl.interrupt()` all run outside `_lock`. | `_SyncQueue` throughout | By absence of deadlocks in hook and callback tests |
| **I5** | **One `kill` flag decides `must_complete`.** Every abort path takes `kill: bool`; `kill=False` spares `must_complete` tasks. | `_abort` / `_abort_tasks` | M15 (3 tests) |
| **I6** | **Every blocking wait is interruptible.** Rate pauses, retry delays, attempt waits, and capacity waits all wake on cancellation or shutdown. | `_Ctl`, `cancel_ev.wait`, `wake`, sentinels, condition notifies | Timeout and cancel tests per backend |
| **I7** | **Spawning stays possible while halted**, so `must_complete` work released after an abort still finds a worker. | both `_spawn_workers` | M03, M04 |
| **I8** | **Loop affinity** (async engine): engine state is touched only on the loop thread. Cross-thread entry points hop there (`_cancel_task`, `cancel()`, `SharedQueue._marshal`). | `AsyncQueue`, `SharedQueue` | Cross-thread tests in `test_shared_queue.py` and `test_handle.py` |
| **I9** | **Checkpoints record successes only**, so failures and cancellations run again on the next pass. | `Checkpoint._watch` | M12 (5 tests) |
| **I10** | **Batches are all-or-nothing on a bounded `AsyncQueue`.** A `map()` / `group()` that does not fit raises `QueueFullError` before anything is submitted. | `_SubmitPlane._room`, `_require_room` | M25 |
| **I11** | **A checkpoint key identifies the call, not just the input.** List inputs are prefixed, because a list is one argument while a tuple is splatted; a partial's configuration is part of a heterogeneous key; a lambda needs an explicit namespace. | `_task_key`, `_call_keyable`, `_default_namespace` | M22, M23, M24 |


---

## 3. Module-by-module review

Each module section has the same shape: purpose, a symbol table (every class, function, and
method), checks, questions, the probe that exercises it, and the tests, coverage, and drills that
bear on it. Line ranges live only in Appendix D, which is regenerated from the source every time the
guide is assembled, so they cannot drift. It also lists every symbol as one flat index, so you can
confirm nothing was skipped.

### 3.1 `exceptions.py`: the error hierarchy

[`src/osiiso/exceptions.py`](../src/osiiso/exceptions.py) · 50 lines · imports `result` under `TYPE_CHECKING` only

| Symbol | Notes |
|---|---|
| `OsiisoError(Exception)` | Root of everything osiiso raises |
| `ClosedError(OsiisoError)` | Submission to a closed, draining, or halted queue |
| `QueueFullError(OsiisoError)` | Bounded-queue overflow |
| `ExecutionError(OsiisoError)` | Carries the offending `TaskResult`s |
| `ExecutionError.__init__` | Builds the message by counting statuses |

- [ ] **C-EXC.1** All three concrete exceptions derive from `OsiisoError`, which derives from `Exception`
  (not `BaseException`), so `except Exception` catches them.
- [ ] **C-EXC.2** `ExecutionError.__init__` stores `results` as a tuple. It counts `status == "failed"`
  as failed and *everything else* as cancelled. Confirm that every caller only ever passes failed or
  cancelled results: the only caller is `RunSummary.raise_for_errors`.
- [ ] **C-EXC.3** `TaskResult` is imported only under `TYPE_CHECKING`, which is why `result.py` can
  import `ExecutionError` at module level without an import cycle.
- [ ] **C-EXC.4** The `QueueFullError` docstring matches behaviour. `AsyncQueue._enqueue` raises it
  immediately, and `_require_room` raises it for a `map()` / `group()` that would not fit, before any
  of it is submitted; `_SyncQueue._enqueue` raises it only when the submitting thread is one of the
  queue's own (`_inside()`), and otherwise blocks.

**Q-EXC.1** What message does `ExecutionError([])` produce, and can any code path in the library
construct one with an empty list?

### 3.2 `options.py`: `TaskOptions` and `resolve_opts`

[`src/osiiso/options.py`](../src/osiiso/options.py) · 119 lines · no package imports

| Symbol | Notes |
|---|---|
| `TaskOptions` (frozen, slots) | 12 fields: `priority`, `must_complete`, `timeout`, `retries`, `retry_delay`, `backoff`, `delay`, `run_at`, `name`, `group_id`, `detached`, `metadata` |
| `TaskOptions.__post_init__` | Range validation |
| `TaskOptions.replace` | `dataclasses.replace`, which re-runs validation |
| `OPTION_FIELDS` | Derived from `dataclasses.fields` |
| `_DEFAULT` | The shared default instance |
| `resolve_opts` | The single merge function behind every submission API |

- [ ] **C-OPT.1** The class is `frozen=True, slots=True`. `_DEFAULT` is shared by every submission
  without options, and `_Task.opts` in `core.py` defaults to a shared `TaskOptions()`. Confirm that
  nothing mutates an options object: search the package for `object.__setattr__` (there are no hits).
- [ ] **C-OPT.2** `__post_init__` validates `timeout > 0`, `retries >= 0`, `retry_delay >= 0`,
  `backoff > 0`, `delay >= 0`, that `delay` and `run_at` are mutually exclusive, and that `priority`
  is a finite real number and not a `bool`. An incomparable priority used to be accepted and hang the
  queue (R-01, fixed; drill M21). Now list what is still **not** validated: `retries` type (a float
  is accepted) and `run_at` in the past (clamped later by `_schedule_target`).
- [ ] **C-OPT.3** `replace()` goes through `dataclasses.replace`, so you cannot build an invalid
  object through it.
- [ ] **C-OPT.4** `resolve_opts` takes the fast path first: with no overrides it returns `opts` or
  `_DEFAULT` without allocating. Unknown keys raise `TypeError` with the names sorted. With no base
  it constructs a fresh object; otherwise it calls `dataclasses.replace`, and overrides win.
- [ ] **C-OPT.5** `OPTION_FIELDS` is computed, not hand-maintained, so adding a field cannot leave it
  stale.

**Q-OPT.1** Why is it safe for all 10,000 tasks of a `map()` to share one `TaskOptions` instance?
**Q-OPT.2** `q.submit(fn, opts=my_opts, name="x")`: which object ends up on the task, and is
`my_opts` changed?
**Q-OPT.3** If you could add one validation to `__post_init__`, which would it be and why?

### 3.3 `result.py`: `TaskResult`, `RunSummary`, `make_result`

[`src/osiiso/result.py`](../src/osiiso/result.py) · 228 lines · imports `exceptions`

| Symbol | Notes |
|---|---|
| `TaskStatus` | `"succeeded" \| "failed" \| "cancelled"` |
| `TaskResult` (frozen, slots) | 17 fields: identity, outcome, timing, `metadata` |
| `RunSummary` (frozen, slots) | Aggregate for one `run()` or one group wait |
| `RunSummary.errors` / `.values` / `.ok` | Properties |
| `RunSummary.by_task_id` / `.by_name` / `.by_group` | Index helpers |
| `RunSummary.successes` / `.cancellations` | Methods (unlike `errors`, a property) |
| `RunSummary.raise_for_errors` | Raises `ExecutionError` |
| `RunSummary.display` | Prints to stdout |
| `RunSummary.from_results` | The factory every producer uses |
| `make_result` | The only way engine code builds a `TaskResult` |

- [ ] **C-RES.1** `TaskResult.exception` is typed `BaseException | None`, because a task that raises
  `KeyboardInterrupt` is *recorded* as failed rather than killing a worker (confirm in both engines'
  `_attempts`: `except BaseException`).
- [ ] **C-RES.2** `ok` is true only when nothing failed, nothing was cancelled, and the run did not
  time out.
- [ ] **C-RES.3** `values` contains succeeded values in *result order*. For a queue `run()` that is
  **completion order** (both `_record` methods `append`); for a group `wait()` it is **submission
  order** (groups iterate their handles). Code that zips `summary.values` with its inputs is wrong,
  and `group.values()` exists for that purpose.
- [ ] **C-RES.4** `raise_for_errors(include_cancelled=...)` passes only failed (and optionally
  cancelled) results, which satisfies C-EXC.2.
- [ ] **C-RES.5** `from_results` measures `duration` from `run_start` to summary creation, or, when `run_start`
  is omitted, as the span of the results (earliest `created_at` to latest `finished_at`, 0.0 when empty). It
  counts with `Counter`.
- [ ] **C-RES.6** `make_result` copies every identity field from the handle, reads the private
  `handle._started_at` (a deliberate coupling with `handle.py`), and computes `duration` only when
  `started_at is not None`.
- [ ] **C-RES.7** *(Nit)* `errors`, `values`, and `ok` are properties while `successes()` and
  `cancellations()` are methods. Changing that would break the API, so note it rather than filing a bug.

**Q-RES.1** For `AsyncQueue.run()`, are `summary.results` in submission order? Name the line that
decides.
**Q-RES.2** How can you tell, from a `TaskResult` alone, that a task was restored from a checkpoint
rather than run?

#### Probe P1: exceptions, options, results

```python
import dataclasses

from osiiso import ClosedError, ExecutionError, OsiisoError, QueueFullError, RunSummary, TaskOptions, TaskResult
from osiiso.options import _DEFAULT, OPTION_FIELDS, resolve_opts

print("1.", OPTION_FIELDS == {f.name for f in dataclasses.fields(TaskOptions)})
print("2.", resolve_opts(None, {}) is _DEFAULT)
base = TaskOptions(retries=2)
print("3.", resolve_opts(base, {}) is base)
merged = resolve_opts(base, {"priority": 1})
print("4.", merged.retries, merged.priority, merged is base)
try:
    resolve_opts(None, {"retry": 1})
except TypeError as e:
    print("5.", "TypeError:", e)
for bad in ({"timeout": 0}, {"retries": -1}, {"backoff": 0}, {"delay": 1, "run_at": 2}):
    try:
        TaskOptions(**bad)
    except ValueError as e:
        print("6.", "ValueError:", e)
try:
    base.replace(retry_delay=-1)
except ValueError as e:
    print("7.", "replace() re-validates:", e)
print("8.", all(issubclass(c, OsiisoError) for c in (ClosedError, QueueFullError, ExecutionError)))

ok = TaskResult("a", "f", "succeeded", value=1)
bad = TaskResult("b", "f", "failed", exception=ValueError("x"))
can = TaskResult("c", "g", "cancelled", group_id="grp")
print("9.", str(ExecutionError([bad, can])), "|", str(ExecutionError([])))
s = RunSummary.from_results([ok, bad, can])
print("10.", s.total_submitted, s.succeeded, s.failed, s.cancelled, s.ok, s.values, [r.task_id for r in s.errors])
print("11.", sorted(s.by_name()), list(s.by_group()), [r.task_id for r in s.successes()], [r.task_id for r in s.cancellations()])
for flag in (False, True):
    try:
        s.raise_for_errors(include_cancelled=flag)
    except ExecutionError as e:
        print("12.", f"include_cancelled={flag}:", e, len(e.results))
print("13.", RunSummary.from_results([ok], timed_out=True).ok)
```

Expected output:

```text
1. True
2. True
3. True
4. 2 1 False
5. TypeError: Unknown task option(s): retry
6. ValueError: timeout must be > 0
6. ValueError: retries must be >= 0
6. ValueError: backoff must be > 0
6. ValueError: delay and run_at are mutually exclusive
7. replace() re-validates: retry_delay must be >= 0
8. True
9. 1 task(s) failed; 1 task(s) cancelled | 0 task(s) failed
10. 3 1 1 1 False (1,) ['b']
11. ['f', 'g'] [None, 'grp'] ['a'] ['c']
12. include_cancelled=False: 1 task(s) failed 1
12. include_cancelled=True: 1 task(s) failed; 1 task(s) cancelled 2
13. False
```

**Tests:** `tests/test_exceptions.py` (17), `tests/test_options.py` (30), `tests/test_result.py` (26).
All three modules are at 100% coverage. **Drills:** M18 (`resolve_opts` stops rejecting unknown
names) and M21 (priority validation removed) are both caught.

### 3.4 `handle.py`: the two handle flavours

[`src/osiiso/handle.py`](../src/osiiso/handle.py) · 329 lines · imports `result`

Handles are the concurrency-sensitive heart of the library. Worker threads and coroutines write them;
arbitrary user threads and event loops read them. `_BaseHandle` owns the state and the finish
protocol, and the subclasses only decide how waiters are woken.

| Symbol | Notes |
|---|---|
| `TaskState` | `pending, running, retrying, succeeded, failed, cancelled` |
| `_BaseHandle` | Slots, identity, readers, callbacks, finish protocol |
| `_BaseHandle._pending_error` / `._cancelled_error` | Per-flavour exception classes |
| `__init__`, `__repr__` | Keyword-only construction (tests build handles directly) |
| `status`, `attempts` (properties); `done`, `cancelled`, `result`, `exception`, `value`, `cancel` | Readers |
| `add_done_callback`, `_invoke_callback` | Callback registration and contained invocation |
| `_mark_running`, `_mark_retrying` | Attempt bookkeeping |
| `_mark_finished`, `_store_result`, `_invoke_callbacks` | The finish protocol |
| `_finish_locked`, `_finish_unlocked` | Subclass hooks (no-ops here) |
| `TaskHandle` | `_waiters`, `_resolved`; `__await__`, `wait`, both finish hooks |
| `_resolve` | Sets a waiter's result unless it is already done |
| `SyncTaskHandle` | `_cond` shares the base lock; `wait(timeout)`; `_finish_locked` |

- [ ] **C-HND.1** `__slots__` is complete. Every attribute assigned in `__init__` is slotted in its
  class, so handles have no `__dict__` (check `TaskHandle` adds `_waiters` and `_resolved`, and
  `SyncTaskHandle` adds `_cond`).
- [ ] **C-HND.2** `_store_result` is the **only** writer of `_result`. It runs under `_lock`, returns
  `None` if a result already exists (I2), detaches the callback list under the lock, and calls
  `_finish_locked` inside the lock and `_finish_unlocked` after it.
- [ ] **C-HND.3** `add_done_callback` has no gap and no double call. Registration happens under the
  lock only while `_result is None`; otherwise the callback is invoked immediately *outside* the lock.
  Together with C-HND.2, a callback runs exactly once.
- [ ] **C-HND.4** `_mark_finished` = `_store_result` + `_invoke_callbacks`. It is used by restored
  handles and tests. The queues call the two halves separately so they can update their accounting in
  between (I3).
- [ ] **C-HND.5** In `TaskHandle.wait()`: fast path; the waiter future is created on the *caller's*
  running loop **before** taking the lock; `_result` is re-checked under the lock; the waiter is
  discarded in `finally` (the awaiting coroutine may itself be cancelled).
- [ ] **C-HND.6** `_finish_locked` snapshots and clears `_waiters` under the lock, so no waiter can
  register after the snapshot without seeing `_result`. `_finish_unlocked` resolves a waiter on the
  loop running in the current thread directly, and every other waiter with
  `loop.call_soon_threadsafe(_resolve, …)`. It skips done waiters and closed loops, and tolerates a
  `RuntimeError` from a loop that is shutting down.
- [ ] **C-HND.7** `_resolve` re-checks `waiter.done()`, because a waiter can be cancelled between the
  snapshot and the callback.
- [ ] **C-HND.8** `SyncTaskHandle._cond` is a `Condition` over the **same** lock as the base class,
  so `_finish_locked` may call `notify_all()`. `wait(timeout)` raises the builtin `TimeoutError`.
- [ ] **C-HND.9** `_pending_error` / `_cancelled_error`: async handles raise
  `asyncio.InvalidStateError` / `asyncio.CancelledError`, sync handles `RuntimeError` /
  `concurrent.futures.CancelledError`. Since Python 3.8 these are two distinct classes:
  `asyncio.CancelledError` derives from `BaseException`, while the `concurrent.futures` one derives
  from `Exception`. So these attributes are load-bearing, and each flavour raises what its ecosystem
  expects. Do not "simplify" them into one.
- [ ] **C-HND.10** `cancel()` returns `False` when the task is done and otherwise delegates to the
  queue. For `AsyncQueue` called from a foreign thread, that delegate returns `True` optimistically,
  because the real cancellation happens later on the loop.
- [ ] **C-HND.11** `_mark_running` stamps `_started_at` only on the first attempt, so
  `TaskResult.duration` covers retries and backoff sleeps.
- [ ] **C-HND.12** Readers such as `done()` and `status` are lock-free single-reference reads. They
  are sound under the GIL; see **R-12** for free-threaded builds.

**Q-HND.1** Why is the waiter future created before `self._lock` is acquired in `wait()`, and
what would go wrong if it were created inside the lock?
**Q-HND.2** A handle is awaited from two event loops on two threads, and the task finishes on a
third. Trace how each waiter is resolved.
**Q-HND.3** What prevents a done-callback from running twice if `_store_result` races with
`add_done_callback`?

**Tests:** `tests/test_handle.py` (47, including `TestCrossThreadResolution`). Coverage is 97%. The
uncovered lines are `__repr__` (never called by a test; P2 line 8 exercises it), the under-lock
re-check in `wait()` (a narrow race), the `RuntimeError` branch for a loop that is shutting down, and
`_resolve`'s already-done branch. **Drill:** M17 (always hop through `call_soon_threadsafe`) passes the suite, as
expected: the direct path is a pure optimisation with identical semantics.

### 3.5 `group.py`: groups and completion-order iteration

[`src/osiiso/group.py`](../src/osiiso/group.py) · 162 lines · imports `handle`, `result`

| Symbol | Notes |
|---|---|
| `as_completed(handles)` | Async generator |
| `iter_completed(handles, timeout)` | Blocking generator with one shared deadline |
| `_GroupBase[H]` | `group_id`, `handles` tuple, `__iter__`, `__len__`, `__repr__`, `cancel` |
| `TaskGroup` | `wait`, `values`, `as_completed` (async) |
| `SyncTaskGroup` | `wait(timeout)`, `values(timeout)`, `as_completed(timeout)` |

- [ ] **C-GRP.1** `as_completed` wraps each `h.wait()` in a future, loops on
  `asyncio.wait(FIRST_COMPLETED)`, and cancels leftover futures in `finally`, so a `break` leaks
  nothing.
- [ ] **C-GRP.2** `iter_completed` registers `done_q.put` as each handle's done-callback, then makes
  `len(handles)` gets against one deadline, translating `queue.Empty` into `TimeoutError`. If you
  abandon the generator, the callbacks stay registered until the handles finish. That is harmless:
  they only put into an unreferenced queue.
- [ ] **C-GRP.3** `TaskGroup.wait()` awaits handles sequentially in submission order, so its summary
  is in submission order. Contrast this with Q-RES.1.
- [ ] **C-GRP.4** `values()` calls `raise_for_errors(include_cancelled=True)`, so a returned tuple is
  **always** aligned 1:1 with the inputs.
- [ ] **C-GRP.5** `SyncTaskGroup.wait(timeout)` hands each handle the *remaining* share of one
  deadline. On expiry it raises `TimeoutError` and returns no partial summary (a design choice).
- [ ] **C-GRP.6** *(Nit)* A group summary's `duration` runs from the `wait()` call, not from
  submission.

**Q-GRP.1** What does `values()` guarantee that `summary.values` does not, and what does that
guarantee cost the caller?

#### Probe P2: handles and groups, driven by hand

```python
import asyncio

from osiiso import ExecutionError, SyncTaskGroup, TaskGroup, iter_completed
from osiiso.handle import SyncTaskHandle, TaskHandle
from osiiso.result import TaskResult


def mk(cls, tid="t1"):
    return cls(task_id=tid, name="job", priority=3, must_complete=False, created_at=0.0, cancel_fn=lambda _id: True)


h = mk(SyncTaskHandle)
for call in (h.result, h.exception, h.value):
    try:
        call()
    except Exception as e:
        print("1.", f"sync {call.__name__}() before done ->", type(e).__name__)
try:
    mk(TaskHandle).result()
except Exception as e:
    print("2.", "async result() before done ->", type(e).__name__)
print("3.", "cancel() while pending delegates to cancel_fn ->", h.cancel())
seen = []
h.add_done_callback(lambda _: seen.append("registered early"))
first = h._mark_finished(TaskResult("t1", "job", "cancelled", message="stop"))
second = h._mark_finished(TaskResult("t1", "job", "succeeded"))
print("4.", "first/second _mark_finished ->", first, second)
h.add_done_callback(lambda _: seen.append("registered late"))
print("5.", seen, h.status, h.cancelled(), "cancel() after done ->", h.cancel())
try:
    h.value()
except BaseException as e:
    print("6.", "sync value() on cancelled ->", f"{type(e).__module__}.{type(e).__name__}")
a = mk(TaskHandle)
a._mark_finished(TaskResult("t1", "job", "cancelled"))
try:
    a.value()
except BaseException as e:
    print("7.", "async value() on cancelled ->", f"{type(e).__module__}.{type(e).__name__}")
print("8.", repr(mk(SyncTaskHandle, "0123456789abcdef")))

g = SyncTaskGroup("g", [mk(SyncTaskHandle, "x"), mk(SyncTaskHandle, "y")])
print("9.", len(g), repr(g))
try:
    g.wait(timeout=0.05)
except TimeoutError as e:
    print("10.", "SyncTaskGroup.wait budget exhausted ->", type(e).__name__)
x, y = g.handles
y._mark_finished(TaskResult("y", "job", "succeeded", value=2))
x._mark_finished(TaskResult("x", "job", "succeeded", value=1))
print("11.", "values() keeps submission order:", g.values(), "| iter_completed over done handles:", [t.task_id for t in iter_completed(g.handles)])


async def main():
    ok, cancelled = mk(TaskHandle, "p"), mk(TaskHandle, "q")
    grp = TaskGroup("tg", [ok, cancelled])
    cancelled._mark_finished(TaskResult("q", "job", "cancelled"))  # q finishes first...
    order = []
    async for h in grp.as_completed():
        order.append(h.task_id)
        if h is cancelled:
            ok._mark_finished(TaskResult("p", "job", "succeeded", value=1))  # ...and p only after q was yielded
    print("12.", "as_completed order:", order)
    try:
        await grp.values()
    except ExecutionError as e:
        print("13.", "TaskGroup.values() ->", e)
    summary = await grp.wait()
    print("14.", "TaskGroup.wait() ->", summary.succeeded, summary.cancelled, [r.task_id for r in summary.results])


asyncio.run(main())
```

Expected output:

```text
1. sync result() before done -> RuntimeError
1. sync exception() before done -> RuntimeError
1. sync value() before done -> RuntimeError
2. async result() before done -> InvalidStateError
3. cancel() while pending delegates to cancel_fn -> True
4. first/second _mark_finished -> True False
5. ['registered early', 'registered late'] cancelled True cancel() after done -> False
6. sync value() on cancelled -> concurrent.futures._base.CancelledError
7. async value() on cancelled -> asyncio.exceptions.CancelledError
8. SyncTaskHandle('job', status='pending', id=01234567)
9. 2 SyncTaskGroup('g', tasks=2)
10. SyncTaskGroup.wait budget exhausted -> TimeoutError
11. values() keeps submission order: (1, 2) | iter_completed over done handles: ['x', 'y']
12. as_completed order: ['q', 'p']
13. TaskGroup.values() -> 1 task(s) cancelled
14. TaskGroup.wait() -> 1 1 ['p', 'q']
```

Lines 12 and 14 together prove C-GRP.3: completion order is `q, p`, but the summary is in submission
order `p, q`.

**Tests:** `tests/test_group.py` (21), plus `iter_completed` tests in `test_thread_queue.py`.
Coverage is 96%; the uncovered lines are `as_completed`'s leftover-future cancellation (abandoning
the generator early) and `_GroupBase.__repr__`, which P2 line 9 exercises.

### 3.6 `checkpoint.py`: completion tracking keyed by input

[`src/osiiso/checkpoint.py`](../src/osiiso/checkpoint.py) · 321 lines · no package imports; `sqlite3` imported lazily

| Symbol | Notes |
|---|---|
| `_SCHEMA`, `_CHUNK` | One table, `PRIMARY KEY (namespace, key) WITHOUT ROWID`; 500 keys per `IN (…)` |
| `Hit(NamedTuple)` | `value`, `has_value` |
| `canonical_key(entry)` | Sorted-key compact JSON |
| `_default_encode` | Compact JSON |
| `Checkpoint.__init__` | Opens SQLite; WAL, `synchronous=NORMAL`, autocommit |
| `__repr__`, `__enter__`, `__exit__` | `__repr__` runs a query |
| `is_done`, `lookup`, `record`, `count`, `namespaces`, `clear` | Store API |
| `close`, `_ensure_open` | Idempotent close; use-after-close guard |
| `_watch(handle, ns, key)` | The done-callback that records successes |

- [ ] **C-CKP.1** The schema's `encoding` column (`"json"` / `"none"`) is what distinguishes "stored
  `None`" from "value not stored" (`store_values=False`).
- [ ] **C-CKP.2** `canonical_key` uses sorted keys and compact separators; a non-JSON input raises
  `TypeError` that points the user at `key=`.
- [ ] **C-CKP.3** `__init__`: `check_same_thread=False` + a `threading.Lock` serialise all access;
  `isolation_level=None` means every statement autocommits. If a `PRAGMA` or the schema raises, the
  connection is closed before re-raising (R-13, fixed; drill M29).
- [ ] **C-CKP.4** `lookup` de-duplicates keys while preserving order, queries in chunks **under** the
  lock, and decodes **outside** it. Undecodable rows are logged and omitted, so the task runs again.
- [ ] **C-CKP.5** `record`: an encode failure logs, returns `False`, and writes nothing (it fails
  toward re-running). It uses `INSERT OR REPLACE`, and `recorded_at` is wall-clock time because the
  row must outlive the process.
- [ ] **C-CKP.6** `_watch` records only when `h.status == "succeeded"` (I9). It runs on whichever
  thread resolves the handle. If the checkpoint was closed first, `record` raises `RuntimeError`,
  which the handle's callback containment logs. `__exit__`'s docstring tells users to close the queue
  first.
- [ ] **C-CKP.7** JSON changes types on the round trip: tuples come back as lists, dict keys as
  strings, and non-JSON values cannot be stored. P8 line 6 demonstrates this.
- [ ] **C-CKP.8** `canonical_key` encodes a tuple and a list identically, but `_fan` splats a tuple
  and passes a list as one argument. `_task_key` therefore prefixes a list's key with `list:`, which
  no JSON document can start with (R-05, fixed; drill M22). Inside an argument, tuples and lists
  remain indistinguishable; `key=` is the escape hatch.

**Q-CKP.1** Why are keys derived from inputs rather than from pickled tasks or `repr()`?
**Q-CKP.2** The failure model is at-least-once. Where exactly is the window in which a completed
task can run again?
**Q-CKP.3** Restored tasks are excluded from `RunSummary`. What breaks for a user who reads
`summary.values` on a resumed run, and what should they use instead?

#### Probe P8: checkpoint keys, resume, and sharp edges

```python
from functools import partial

from osiiso import Checkpoint, ThreadQueue, tmap
from osiiso.checkpoint import canonical_key
from osiiso.core import _task_key

print("1.", canonical_key({"b": 1, "a": [1, (2, 3)]}), "| task keys:", _task_key((1, 2), None), _task_key([1, 2], None))
try:
    canonical_key(object())
except TypeError as e:
    print("2.", "TypeError:", str(e).split(" — ")[0])

FAIL_ON = {2}
ran = []


def flaky(x):
    ran.append(x)
    if x in FAIL_ON:
        raise ValueError(f"fails on {x}")
    return x * 10


with Checkpoint(":memory:") as cp:
    with ThreadQueue(workers=2) as q:
        g = q.group(flaky, [1, 2, 3], checkpoint=cp)
        q.run()
    print("3.", "pass 1:", [h.status for h in g], "| recorded:", cp.count("flaky"), cp.namespaces())
    FAIL_ON.clear()
    ran.clear()
    with ThreadQueue(workers=2) as q:
        g = q.group(flaky, [1, 2, 3], checkpoint=cp)
        s = q.run()
    print("4.", "pass 2 ran only:", ran, "| values:", g.values(), "| attempts:", [h.result().attempts for h in g],
          "| summary.total_submitted:", s.total_submitted)
    print("5.", "restored message:", g.handles[0].result().message)

    def pair(x):
        return (x, x)

    first = tmap(pair, [1], checkpoint=cp)
    again = tmap(pair, [1], checkpoint=cp)
    print("6.", "JSON round-trip: fresh", first, "| restored", again)

with Checkpoint(":memory:", store_values=False) as cp:
    tmap(flaky, [5], checkpoint=cp)
    print("7.", "store_values=False restores:", tmap(flaky, [5], checkpoint=cp),
          "|", ThreadQueue().group(flaky, [5], checkpoint=cp).handles[0].result().message)

cp = Checkpoint(":memory:")
cp.close()
try:
    cp.count()
except RuntimeError as e:
    print("8.", "RuntimeError:", str(e).split(" — ")[0], "|", repr(cp))


def count(*args):
    return len(args)


class Session:
    pass


def fetch(session, url):
    return url.upper()


with Checkpoint(":memory:") as cp:
    tmap(count, [(1, 2)], checkpoint=cp)
    print("9.", "a list input is not restored from a tuple input:", tmap(count, [[1, 2]], checkpoint=cp))
    try:
        tmap(lambda x: x, [1], checkpoint=cp)
    except ValueError as e:
        print("10.", "ValueError:", str(e).split(" — ")[0])
    with ThreadQueue(workers=1) as q:
        g = q.group([(partial(fetch, Session()), "a")], checkpoint=cp, namespace="etl")
        q.run()
    print("11.", "a partial binding a session:", g.values(), "| stored key:", cp.lookup("etl", ['["fetch",["<Session>"],{},["a"]]']) != {})
```

Expected output:

```text
1. {"a":[1,[2,3]],"b":1} | task keys: [1,2] list:[1,2]
2. TypeError: cannot derive a checkpoint key from object
3. pass 1: ['succeeded', 'failed', 'succeeded'] | recorded: 2 ('flaky',)
4. pass 2 ran only: [2] | values: (10, 20, 30) | attempts: [0, 1, 0] | summary.total_submitted: 1
5. restored message: restored from checkpoint
6. JSON round-trip: fresh ((1, 1),) | restored ([1, 1],)
7. store_values=False restores: (None,) | restored from checkpoint (value not retained)
8. RuntimeError: checkpoint is closed | Checkpoint(':memory:', closed)
9. a list input is not restored from a tuple input: (1,)
10. ValueError: checkpointing a <lambda> needs an explicit namespace=
11. a partial binding a session: ('A',) | stored key: True
```

Line 9 is the R-05 fix (a list is one argument, so `count` returns 1). Line 10 is R-11, and line 11
is R-25: the session is keyed by its type name, so a new `Session` after a restart still resumes.

**Tests:** `tests/test_checkpoint.py` (53). Coverage is 99%; the only uncovered line is `__repr__`
on a closed store, which P8 line 8 exercises. **Drills:** M12 (record every status; 5 tests), M22,
M23, M24, and M29 are all caught.

### 3.7 `core.py`: the submission plane and the shared queue base

[`src/osiiso/core.py`](../src/osiiso/core.py) · 782 lines · imports `checkpoint`, `exceptions`, `group`, `handle`, `options`, `result`

This is the largest module and the most important one to review slowly. It holds the helpers every
engine uses, the task record, the rate limiter, the whole public submission API (`submit`, `map`,
`group`, `task`), the configuration base both engines inherit, and `BoundTask`.

#### 3.7.1 Helpers

| Symbol | Notes |
|---|---|
| `logger` | `getLogger("osiiso")`, the library-wide logger |
| `FailPolicy`, `QueueMode`, `TimeoutPolicy` | Literal aliases used in every signature |
| `_callable_name(fn)` | Display name; sees through `partial` |
| `_is_async_callable(fn)` | A coroutine function, a partial of one, or an object with an `async def __call__` |
| `_auto_limit(per_cpu, floor)` | `max(floor, min(32, cpu_count * per_cpu))` |
| `_schedule_target(opts)` | `delay` / `run_at` → absolute `perf_counter` target |
| `_emit(cb, *args)` | Calls user hooks with containment |
| `_Task` | `@dataclass(order=True, slots=True)`; ordered by `(priority, seq)` only |
| `_stop_task(seq)` | Sentinel with `priority=inf`, `fn=None` |
| `_RateGate` | GCRA; `reserve()` returns the sleep needed |
| `_check_run_args` | Validates `run()`'s overrides |
| `_fan(fn, entry)` | Mapping → kwargs, tuple → args, else one argument |
| `_group_entry(entry)` | Validates `(callable, *args)` |
| `_call_keyable(fn, args)` | Checkpoint stand-in for heterogeneous entries |
| `_bound_value(value)` | A partial's bound value as keyed: JSON kept, anything else by type name |
| `_default_namespace(fn)` | The callable's name; refuses a lambda |
| `_require_room(needed, room)` | `QueueFullError` when a batch does not fit |
| `_never_cancels` | `cancel_fn` for restored handles (never actually called) |
| `_task_key(entry, key_fn, keyable)` | Checkpoint key derivation |

- [ ] **C-CORE.1** `_callable_name`: a coroutine object gives its code name; any other awaitable gives
  its type name. It unwraps nested `partial`s and falls back to the type name for callable
  instances. Every lambda is named `"<lambda>"`, so `_default_namespace` refuses to use that name:
  checkpointing a lambda requires `namespace=` (R-11, fixed; drill M24).
- [ ] **C-CORE.2** `_schedule_target` uses only the monotonic clock. A `run_at` in the past becomes
  "now" (`max(0.0, …)`); wall-clock time enters the engine in exactly one place.
- [ ] **C-CORE.3** `_emit` catches `BaseException` raised *by a hook* and logs it. A hook can never
  kill a worker or the loop, and a `KeyboardInterrupt` raised inside a hook is swallowed. Decide
  whether that is acceptable: it is intentional containment.
- [ ] **C-CORE.4** `_Task` compares only `(priority, seq)`. `seq` is unique per queue, so `fn` and
  `handle` are never compared, and sentinels sort after all real work. `priority` is validated as a
  finite real number in `TaskOptions`, because one incomparable value would break every later heap
  operation (R-01, fixed; drill M21).
- [ ] **C-CORE.5** `_RateGate.reserve()` works as follows: `tat = max(self._tat, now)`,
  `self._tat = tat + interval`, then it returns `max(0, tat - tau - now)` with
  `tau = (burst - 1) * interval`. After an idle period the first `burst` calls return 0. It is
  consulted **per attempt**, so retries consume slots. A reservation whose sleep is then cancelled
  still consumed its slot (R-15).
- [ ] **C-CORE.6** `_fan`: a **list** element is passed as *one* argument, and only a `tuple` is
  splatted. Their JSON is identical, so `_task_key` prefixes a list's key with `list:` (C-CKP.8;
  R-05, fixed; drill M22).
- [ ] **C-CORE.7** `_call_keyable` keeps the 1.1.x key shape `[name, args]` for plain callables,
  which is what keeps old checkpoints resumable. For partials it uses
  `[name, bound_args, bound_keywords, args]`, with each bound value passed through `_bound_value`:
  JSON-encodable configuration is kept, and anything else (a session, a client) becomes
  `"<TypeName>"`. "JSON-encodable" is tested with `sort_keys=True`, matching `canonical_key`, so a dict
  with unsortable keys (`{1: "a", "b": 2}`) also becomes `"<dict>"` instead of failing later. Without
  any of that, a partial binding a session raised `TypeError` (R-25, fixed; drill
  M23).
- [ ] **C-CORE.8** `_task_key`: a user `key_fn` always sees the *original* entry, and its result is
  passed through `str()`.
- [ ] **C-CORE.8a** `_is_async_callable` tries `iscoroutinefunction` (which sees through partials),
  then the *type's* `__call__`, so an instance with `async def __call__` counts. `AsyncQueue._call`
  awaits these directly, and `ThreadQueue._validate_fn` rejects them (R-16, fixed; drill M27).

#### 3.7.2 `_SubmitPlane[H, G]`: the public submission API

| Method | Notes |
|---|---|
| `_enqueue`, `_cancel_task` | Abstract; implemented by each engine |
| `_batch(call, *args)` | The hook for multi-task submissions (SharedQueue overrides it) |
| `_room()` | Free slots when a full queue raises (a bounded `AsyncQueue`), else `None` |
| `_make_handle` | The only place a handle is constructed |
| `_new_task` | Handle + `_Task` with the next `seq` |
| `_restored_handle` | An already-succeeded handle for a checkpoint hit |
| `_enqueue_tracked` | Checkpointed fan-out |
| `_map`, `_group` | Bodies of `map()` / `group()` |
| `submit`, `map`, `group`, `task` | Public API |

- [ ] **C-CORE.9** The class is generic over the handle and group types, so `AsyncQueue.submit()`
  is *statically* a `TaskHandle` and `ThreadQueue.group()` a `SyncTaskGroup`. Probe P10 proves this
  with `reveal_type`.
- [ ] **C-CORE.10** `submit(fn, /, *args, opts=None, **overrides)`: `fn` is positional-only, and every
  keyword is an *option* override. The task's own keyword arguments go through `functools.partial`.
  `resolve_opts` runs on the **calling** thread, before any SharedQueue marshaling.
- [ ] **C-CORE.11** `map` and `group` both go through `self._batch(...)`. Confirm there is no other
  path from the public API into `_map` / `_group`.
- [ ] **C-CORE.12** Without a checkpoint, `_map` **streams** element by element, unless `_room()`
  reports a queue that raises when full (a bounded `AsyncQueue`). Then it takes at most `room + 1`
  inputs and refuses the batch whole with `QueueFullError` if they do not fit (I10; R-06, fixed;
  drill M25). `_group` and `_enqueue_tracked` apply the same check, and restored checkpoint inputs do
  not count against it. With a checkpoint, inputs are materialised and every key is derived before
  anything is submitted.
- [ ] **C-CORE.13** `_group` resolves the group id in this order: explicit `group_id`, then
  `opts.group_id`, then a generated `group-<n>` from `_group_ids`, a counter created once in
  `_QueueBase.__init__` and never reset, so generated ids stay unique for the queue's life (R-09,
  fixed; drill M26). Heterogeneous entries are
  **all validated before any is submitted**; drill M19 is caught by
  `test_invalid_group_entry_submits_nothing`.
- [ ] **C-CORE.14** A checkpointed heterogeneous group requires `namespace=` or an explicit
  `group_id=`, because a generated id would never match on resume.
- [ ] **C-CORE.15** `_enqueue_tracked` does one batched `lookup`. For each hit it builds a restored
  handle, which is never enqueued, so it costs no worker and never reaches `_results`. Otherwise it
  calls `_enqueue` and then `cp._watch(...)`. Attaching the watch *after* enqueue is race-free even if
  the task has already finished, because `add_done_callback` fires immediately for a done handle
  (C-HND.3).
- [ ] **C-CORE.16** `task()` returns a decorator producing a `BoundTask` with pre-resolved options.

#### 3.7.3 `_QueueBase[H, G]`: configuration and bookkeeping

| Member | Notes |
|---|---|
| `__init__` | Validates and stores the shared constructor arguments; creates `_results`, `_waiting`, and `_group_ids` |
| `closed`, `results`, `clear_results` | Lock-free (single atomic operations under the GIL) |
| `_reset_state` | Counters and lifecycle flags; reused by `reset()` |
| `_backlog` | Abstract: ready + running |
| `_target_workers` | Fixed count, or `max(floor, min(auto_limit, backlog))` |
| `_check_accepting` | `ClosedError` if closed, draining, or halted |

- [ ] **C-CORE.17** Validation order and messages: `size`, `workers`, `timeout`, `rate`, `burst`,
  `mode`, `fail_policy`, `on_timeout`. `fail_policy=None` is rejected here, unlike in
  `_check_run_args`, where `None` means "no override".
- [ ] **C-CORE.18** `_running` is set once in `__init__` and deliberately **not** reset by
  `_reset_state`. Confirm that `reset()` refuses to run while `_running` is true, in both engines.
- [ ] **C-CORE.19** `_target_workers` has a floor of 1 in infinite mode, so a service queue always
  has a listener. Auto-scaling never scales down; workers exit only through sentinels.
- [ ] **C-CORE.20** `clear_results()` during a run would skew that run's summary window (it slices
  `_results[idx:]`). The docstring says "between runs"; decide whether that is enough protection.

#### 3.7.4 `BoundTask[H, G]`

| Member | Notes |
|---|---|
| `__init__`, `__call__` | Calling submits; per-call keywords are option overrides |
| `map`, `group` | Delegate to the queue's public methods (so SharedQueue batching applies) |
| `__name__` (property), `__repr__` | Makes it look like the wrapped function in logs |

- [ ] **C-CORE.21** `__call__` goes straight to `_q._enqueue`, which for SharedQueue is the
  marshaling override. `map` and `group` go through the public methods and therefore through
  `_batch`.
- [ ] **C-CORE.22** *(Minor)* `BoundTask` does not preserve `__doc__`, `__wrapped__`, or
  `__qualname__`: `__slots__` prevents `functools.update_wrapper`. Documentation tools will not see
  the wrapped function's docstring.

**Q-CORE.1** Why does the sentinel's `priority=float("inf")` matter for a *graceful* shutdown?
**Q-CORE.2** What is the default checkpoint namespace for `group(fn, items)`, and for
`group([(fn, *a), ...])`?
**Q-CORE.3** What exactly does the `_batch` hook buy `SharedQueue`?
**Q-CORE.4** `_watch` is attached *after* `_enqueue`. On a `ThreadQueue` a worker may finish the task
before `_watch` runs. Why is the completion still recorded?

#### Probe P3: core helpers

```python
from functools import partial

from osiiso.core import _call_keyable, _callable_name, _fan, _group_entry, _RateGate, _stop_task, _Task, _task_key


def f(x=0):
    return x


async def co():
    pass


class Callable:
    def __call__(self):
        pass


print("1.", _callable_name(f), _callable_name(partial(partial(f), x=1)), _callable_name(lambda: 0), _callable_name(Callable()))
c = co()
print("2.", _callable_name(c))
c.close()
print("3.", _fan(f, (1, 2))[1], _fan(f, 5)[1], _fan(f, [1, 2])[1], type(_fan(f, {"x": 1})[0]).__name__, _fan(f, {"x": 1})[1])
print("4.", _call_keyable(f, (1,)), _call_keyable(partial(f, 7), (1,)))
print("5.", _task_key((1, 2), None), _task_key([1, 2], None), _task_key("a", lambda e: e.upper()))
try:
    _group_entry("oops")
except TypeError as e:
    print("6.", "TypeError:", e)
gate = _RateGate(rate=10, burst=3)
print("7.", [round(gate.reserve(), 2) for _ in range(5)])
print("8.", _stop_task(99) > _Task(priority=10**9, seq=0), _Task(1, 5) < _Task(1, 6), _Task(0, 9) < _Task(1, 0))
```

Expected output:

```text
1. f f <lambda> Callable
2. co
3. (1, 2) (5,) ([1, 2],) partial ()
4. ['f', [1]] ['f', [7], {}, [1]]
5. [1,2] list:[1,2] A
6. TypeError: each group entry must be a tuple of (callable, *args)
7. [0.0, 0.0, 0.0, 0.1, 0.2]
8. True True True
```

Lines 3 and 5 together show C-CORE.6: `(1, 2)` and `[1, 2]` make different calls, so they get
different keys.

#### Probe P10: static types (run with mypy, not Python)

```python
from osiiso import AsyncQueue, ProcessQueue, SharedQueue, ThreadQueue

aq = AsyncQueue()
tq = ThreadQueue()


async def fetch(url: str) -> str:
    return url


reveal_type(aq.submit(fetch, "u"))
reveal_type(SharedQueue().map(fetch, ["u"]))
reveal_type(tq.group(print, [1]))
reveal_type(ProcessQueue().start())
bound = aq.task(retries=2)(fetch)
reveal_type(bound)
reveal_type(bound("u"))
reveal_type(tq.group(print, [1]).handles)
```

`python -m mypy p10.py` should reveal, in order:

```text
osiiso.handle.TaskHandle
list[osiiso.handle.TaskHandle]
osiiso.group.SyncTaskGroup
osiiso.processqueue.ProcessQueue
osiiso.core.BoundTask[osiiso.handle.TaskHandle, osiiso.group.TaskGroup]
osiiso.handle.TaskHandle
tuple[osiiso.handle.SyncTaskHandle, ...]
```

When you check a single file, mypy also prints `unused section(s): module = ['uvloop']`. That is
harmless: the override only matters when `loop.py` is part of the checked set.

**Tests:** spread across every queue test file, plus `TestGroupForms` and `TestBoundTask` in
`test_checkpoint.py`. Coverage is 97%. The uncovered lines are the three abstract `raise
NotImplementedError` bodies, `_never_cancels` (by design never invoked), `_is_async_callable`'s
branch for a non-callable, the already-stamped `group_id` branch, and `BoundTask.__name__` /
`__repr__`. **Drills:** M01, M13, M18, M19, M22, M23, M24, M26, and M27 are all caught (§7).

### 3.8 `asyncqueue.py`: the asyncio engine

[`src/osiiso/asyncqueue.py`](../src/osiiso/asyncqueue.py) · 573 lines · imports `core`, `exceptions`, `group`, `handle`, `options`, `result`

`AsyncQueue(_QueueBase[TaskHandle, TaskGroup])`. Everything runs on one event loop, which is why
there is almost no locking (I8). Read the state inventory first, because every method manipulates
these containers.

**State inventory** (constructor and `_new_primitives`):

| Field | Type | Holds |
|---|---|---|
| `_waiting` *(from `_QueueBase`)* | `dict[task_id, _Task]` | Every admitted task not yet claimed (I1) |
| `_dormant` | `dict[task_id, _Task]` | Scheduled tasks submitted before `start()` |
| `_timers` | `dict[task_id, TimerHandle]` | Scheduled tasks armed with `loop.call_later` |
| `_ready` | `asyncio.PriorityQueue[_Task]` | Tasks eligible to run, plus stale entries |
| `_runners` | `dict[task_id, (asyncio.Task, _Task)]` | Attempts in flight |
| `_worker_tasks` | `dict[wid, asyncio.Task]` | Worker coroutines |
| `_idle`, `_wake` | `asyncio.Event` | "Nothing outstanding"; "shutdown happened" (releases an infinite `run()`) |
| `_loop`, `_loop_tid`, `_bind_lock` | — | Loop binding; the only lock in the class |

| Symbol | Group |
|---|---|
| `__init__`, `_new_primitives` | Construction |
| `active_count`, `pending_count`, `stats` | Introspection |
| `start`, `join`, `run`, `shutdown`, `__aenter__`, `__aexit__`, `cancel`, `reset`, `_bind_loop` | Lifecycle |
| `_enqueue`, `_arm`, `_release` | Admission and scheduling |
| `_backlog`, `_spawn_workers`, `_worker`, `_attempts`, `_call` | Execution |
| `_record` | The single completion sink |
| `_cancel_task`, `_cancel_local`, `_withdraw`, `_abort`, `_cancel_pending` | Cancellation |
| `_stop_workers`, `_purge_ready` | Teardown |

Lifecycle:

- [ ] **C-AQ.1** Only three members are safe from another thread: `_cancel_task`, which hops with
  `call_soon_threadsafe`; `cancel()`, which uses `run_coroutine_threadsafe` or runs synchronously
  when no loop is running; and `_bind_loop`, which is guarded by `_bind_lock`. Everything else
  assumes the loop thread (I8).
- [ ] **C-AQ.2** `start()` raises `ClosedError` when closed, binds the loop, clears
  `_halt`/`_timed_out`, sets `_started`, re-arms every dormant task (swap, then iterate), and spawns
  workers. It is idempotent.
- [ ] **C-AQ.3** `run()`: one run at a time (`RuntimeError`); a result-window index; `fail_policy`
  saved and restored in `finally`. On a timeout: `_abort(kill=on_timeout == "cancel")`, then wait
  for idle. Workers are stopped in finite mode, or on the timeout path in infinite mode. The summary
  excludes detached tasks. `strict` raises only after cleanup.
- [ ] **C-AQ.4** `shutdown(force=False)` starts a never-started queue that has outstanding work,
  stops accepting **before** waiting for idle (so no new work can race in), then sets `_halt`,
  stops workers, closes, and sets `_wake`. `force=True` aborts with `kill=True`.
- [ ] **C-AQ.5** `cancel()` never started means a synchronous abort and closed flag; there are no
  workers to stop.
- [ ] **C-AQ.6** `reset()` refuses during a run or while workers exist; `_abort(kill=True)`
  resolves every waiting handle as cancelled; then it resets state, recreates the loop primitives,
  and unbinds the loop (so the queue can move to a new loop).
- [ ] **C-AQ.7** `_bind_loop` refuses to switch loops while workers, runners, or timers exist.

Admission and execution:

- [ ] **C-AQ.8** `_enqueue` guards in order: closed/draining/halted, then full, then bare-awaitable
  rules (no positional args; no retries, because a coroutine object can be awaited only once). It
  registers the task in `_waiting` **before** routing it, and spawning is a no-op until the queue
  has started.
- [ ] **C-AQ.8a** `_room()` returns the free slots when `size` is set and `None` otherwise, so
  `_map` / `_group` can refuse an overflowing batch whole instead of admitting part of it (I10; drill
  M25).
- [ ] **C-AQ.9** `_release` does not check `_waiting`. Confirm why that is safe: `_withdraw` always
  cancels the `TimerHandle`, and a cancelled handle's callback never runs.
- [ ] **C-AQ.10** `_spawn_workers` refuses only when closed or unstarted. It **does** spawn while
  halted (I7): after a timeout with `on_timeout="complete"`, a delayed `must_complete` task released
  by its timer needs a worker even if the auto-scaled pool was empty. Drill M03 re-adds the halt
  guard and one regression test fails.
- [ ] **C-AQ.11** `_worker` claims each task by popping it from `_waiting` and skips stale entries
  (I1). While halted it cancels ordinary tasks. It runs each task as its own `asyncio.Task` (the
  *runner*) so a single task can be cancelled without killing the worker. It tells "the task was
  cancelled" (`runner.cancelled()`) apart from "the worker was cancelled" (re-raise).
- [ ] **C-AQ.12** **Supervisor of last resort.** The worker's `finally` records any handle that is
  still not done. A runner cancelled *before its first step* never enters `_attempts`, because
  Python throws `CancelledError` into the coroutine before its body starts, so without this record
  `run()` would wait forever. This fixed a real `fail_first` hang; drill M02 fails two regression
  tests.
- [ ] **C-AQ.13** `_attempts`: an optional rate-gate sleep, `_mark_running`, `on_start`, then
  `await asyncio.wait_for(self._call(t), timeout)`. `CancelledError` is always re-raised. Any other
  `BaseException` is recorded as a failure. A retry needs `isinstance(exc, Exception)`,
  `attempts <= retries`, and not (halted and not must-complete); each retry multiplies the delay by
  `backoff`. The outer `except CancelledError` records "cancelled" **and re-raises**, which keeps
  `runner.cancelled()` true.
- [ ] **C-AQ.14** `_call` dispatches in this order: bare awaitable, then async callable
  (`_is_async_callable`: a coroutine function, a partial of one, or an object with `async def
  __call__`), then a sync callable through `asyncio.to_thread`, awaiting the result if it is
  awaitable. The sync path uses the loop's **shared default executor**, and a per-task timeout
  abandons that thread rather than stopping it. The class docstring and reference page now say so
  (R-10).

Completion and cancellation:

- [ ] **C-AQ.15** `_record` order: store on the handle, then append, decrement, `fail_first` abort
  (guarded by `not self._halt` so it cannot recurse), callbacks, **then** `_idle.set()`, then
  `on_complete` (I3). Drill M14 swaps idle and callbacks. Finite `run()` would survive that, because
  stop sentinels sort last, but `join()` would return while callback-submitted work is still
  `pending`; `test_join_waits_for_work_submitted_by_a_done_callback` now catches it (R-03, fixed).
- [ ] **C-AQ.16** `_cancel_local` has two outcomes: stop a runner, or withdraw a waiting task. It
  returns `False` for an unknown or finished task. Both operations are O(1).
- [ ] **C-AQ.17** `_withdraw` removes the task from `_waiting`, `_timers` (cancelling the handle),
  and `_dormant`, then `_cancel_pending` closes an owned bare coroutine or cancels an owned future
  before recording it.
- [ ] **C-AQ.18** `_abort` snapshots `_waiting` into a list before withdrawing (mutating a dict while
  iterating it would raise). It spares `must_complete` tasks unless `kill` is set (I5), and cancels
  matching runners.
- [ ] **C-AQ.19** `_stop_workers` sends one sentinel per worker, waits with
  `gather(return_exceptions=True)` so a crashed worker cannot wedge shutdown, then purges stale
  entries and sentinels.

**Q-AQ.1** `fail_policy="fail_first"`, two workers. Task A fails in the same loop iteration in
which B's runner was created. Which line records B, and with what status?
**Q-AQ.2** Why is `_release` allowed to skip the `_waiting` check that `_worker` performs?
**Q-AQ.3** `run(timeout=0.05)` with `on_timeout="complete"`, auto-scaled workers, and a single task
submitted with `delay=0.2, must_complete=True`. Walk through what happens after the timeout.
**Q-AQ.4** Why must `_record` set idle only *after* the done-callbacks, when finite `run()` would
survive the reverse order anyway?
**Q-AQ.5** A plain sync function is submitted to `AsyncQueue` with `timeout=1` and blocks for 10 s.
What happens to the handle, to the thread, and to the loop's default executor?

#### Probe P4: AsyncQueue end to end

```python
import asyncio

from osiiso import AsyncQueue, ClosedError, QueueFullError


async def work(x):
    await asyncio.sleep(0.01)
    return x


async def boom():
    raise ValueError("boom")


order = []


async def rec(tag):
    order.append(tag)


async def main():
    q = AsyncQueue(workers=1)
    for tag, pr in [("c", 5), ("a", 1), ("b", 1), ("d", 3)]:
        q.submit(rec, tag, priority=pr)
    await q.run()
    print("1.", "priority, FIFO within a priority:", order)

    calls = []

    async def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("again")
        return "ok"

    h = q.submit(flaky, retries=2)
    s = await q.run()
    print("2.", "retries:", h.value(), "attempts =", h.attempts, "summary.succeeded =", s.succeeded)

    q2 = AsyncQueue(workers=2, fail_policy="fail_first")
    keep = q2.submit(work, "kept", must_complete=True)
    q2.submit(boom)
    q2.map(work, range(5))
    s = await q2.run()
    print("3.", "fail_first: failed/cancelled/succeeded =", s.failed, s.cancelled, s.succeeded, "| must_complete ->", keep.value())

    for policy in ("complete", "cancel"):
        q3 = AsyncQueue(on_timeout=policy)
        mc = q3.submit(asyncio.sleep, 0.2, must_complete=True)
        q3.submit(asyncio.sleep, 5)
        s = await q3.run(timeout=0.05)
        print("4.", f"on_timeout={policy!r}: timed_out={s.timed_out}, must_complete task -> {mc.status}")

    q4 = AsyncQueue(size=1)
    q4.submit(work, 1)
    try:
        q4.submit(work, 2)
    except QueueFullError as e:
        print("5.", "QueueFullError:", e)
    await q4.shutdown()
    try:
        q4.submit(work, 3)
    except ClosedError as e:
        print("6.", "ClosedError:", e)

    q5 = AsyncQueue()
    c = work(7)
    try:
        q5.submit(c, retries=1)
    except ValueError as e:
        print("7.", "ValueError:", e)
    hc = q5.submit(c)
    print("8.", "bare awaitable:", (await q5.run()).values, "named", repr(hc.name))

    q6 = AsyncQueue()
    d = q6.submit(work, "detached", detached=True)
    late = q6.submit(work, "late", delay=0.05)
    print("9.", "stats before start:", q6.stats)
    s = await q6.run()
    print("10.", "summary excludes detached:", s.values, "| handles still resolve:", d.value(), late.value())

    q7 = AsyncQueue(workers=1)
    grp = q7.group(work, range(1000))
    print("11.", "group.cancel() on 1000 queued ->", grp.cancel(), "| pending =", q7.pending_count)
    s = await q7.run()
    print("12.", "run() after pre-run cancels -> total_submitted =", s.total_submitted, "| queue.results =", len(q7.results))


asyncio.run(main())
```

Expected output:

```text
1. priority, FIFO within a priority: ['a', 'b', 'd', 'c']
2. retries: ok attempts = 3 summary.succeeded = 1
3. fail_first: failed/cancelled/succeeded = 1 5 1 | must_complete -> kept
4. on_timeout='complete': timed_out=True, must_complete task -> succeeded
4. on_timeout='cancel': timed_out=True, must_complete task -> cancelled
5. QueueFullError: queue is full (1 tasks outstanding)
6. ClosedError: queue is not accepting tasks
7. ValueError: a bare awaitable cannot be retried — submit a coroutine function instead
8. bare awaitable: (7,) named 'work'
9. stats before start: {'pending': 2, 'active': 0, 'scheduled': 1, 'completed': 0, 'workers': 0, 'closed': False}
10. summary excludes detached: ('late',) | handles still resolve: detached late
11. group.cancel() on 1000 queued -> 1000 | pending = 0
12. run() after pre-run cancels -> total_submitted = 0 | queue.results = 1000
```

Line 12 is a subtle contract. A `RunSummary` covers only results produced *during* that `run()`, so
cancellations made before the run appear in `queue.results` but not in the summary.

**Tests:** `tests/test_async_queue.py` (97). Coverage is 90%. Each uncovered line is a path no test
takes, so read them:

- `shutdown()` auto-starting a never-started queue.
- `cancel()` called on the loop thread (the `create_task` branch).
- The `_worker` branches for "the worker itself was cancelled" and "halting: cancel an ordinary
  task". The second is unreachable in practice, because `_abort` withdraws every cancellable waiting
  task before a worker could claim one.
- `_call`'s "sync callable returned an awaitable" path, and `_cancel_pending` for non-coroutine
  awaitables (futures).
- The body of `_purge_ready`, because in tests the ready queue is always empty by the time it runs.
- The guard raises in `reset()` and `_bind_loop()`, `_record`'s repeat-call early return,
  `_cancel_local` for an unknown id, and `_abort`'s branch that spares a running `must_complete`
  task.

**Drills:** M02, M03, M05, M14, M16, and M25 are all caught (§7).

### 3.9 `sharedqueue.py`: cross-thread submission

[`src/osiiso/sharedqueue.py`](../src/osiiso/sharedqueue.py) · 108 lines · imports `asyncqueue`

| Symbol | Notes |
|---|---|
| `SharedQueue(AsyncQueue)` | Class docstring holds the usage contract |
| `_enqueue` | Marshal one admission |
| `_batch` | Marshal a whole `map()` / `group()` in one hop |
| `_marshal(call, *args)` | The round-trip |

- [ ] **C-SQ.1** Only `_enqueue` and `_batch` are overridden, so `map()` and `group()` inherit their
  signatures (and types) from `_SubmitPlane`.
- [ ] **C-SQ.2** `_marshal` calls directly when on the loop thread **or** when the loop is not running.
  That makes pre-`start()` use single-threaded, as the docstring requires; it is not thread-safe
  then.
- [ ] **C-SQ.3** From another thread it schedules `_commit` with `call_soon_threadsafe` and blocks on
  a `concurrent.futures.Future`. An exception from `call` is re-raised at the call site, so
  `ClosedError`, `QueueFullError`, and `TypeError` all surface where the user called. A
  `RuntimeError` from a closed loop becomes `ClosedError`.
- [ ] **C-SQ.4** The one-second poll exists only to notice a loop that stopped or closed before
  processing the call. It returns the result if the future completed at the last moment.
- [ ] **C-SQ.5** **Deadlock hazard (R-04).** If the loop thread blocks on the producer, for example
  a coroutine calling `thread.join()` directly, `_marshal` waits forever: the loop still reports
  `is_running()`, so the poll never gives up. No code can detect that (this guide's own first draft
  of P5 hung this way), so the class docstring and the reference page now carry a warning, and a
  submission to an already-closed queue is refused before the round-trip (C-SQ.7; R-04).
- [ ] **C-SQ.6** Option resolution (`resolve_opts`) happens on the producer thread, before the hop,
  so an unknown-option `TypeError` costs no round-trip (`test_unknown_option_raises_on_foreign_thread`).
- [ ] **C-SQ.7** `SharedQueue._enqueue` calls `_check_accepting()` on the calling thread before
  marshaling, so a closed queue refuses a producer without needing the loop at all (drill M30;
  `test_closed_queue_refuses_a_foreign_submit_without_the_loop`).

**Q-SQ.1** Besides speed, what does marshaling a whole `map()` in one hop guarantee that per-task
marshaling would not?

#### Probe P5: SharedQueue across threads

```python
import asyncio
import threading

from osiiso import ClosedError, SharedQueue


async def work(x):
    return x * 2


async def main():
    q = SharedQueue(workers=2, mode="infinite")
    out = {}
    async with q:
        runner = asyncio.create_task(q.run())

        def producer():
            out["loop thread?"] = threading.get_ident() == q._loop_tid
            h = q.submit(work, 21)
            hs = q.map(work, [1, 2, 3])
            done = threading.Event()
            hs[-1].add_done_callback(lambda _: done.set())
            h.add_done_callback(lambda _: None)
            done.wait(5)
            out["values"] = (h.value(), [x.value() for x in hs])

        t = threading.Thread(target=producer)
        t.start()
        await asyncio.to_thread(t.join)
        await q.shutdown()
        await runner
    print("1.", out)

    errors = []
    t = threading.Thread(target=lambda: errors.append(_try_submit(q)))
    t.start()
    await asyncio.to_thread(t.join)  # keep the loop free; a closed queue refuses without it anyway (C-SQ.7)
    print("2.", "submit after shutdown from a thread ->", errors[0])


def _try_submit(q):
    try:
        q.submit(work, 1)
    except ClosedError as e:
        return f"ClosedError: {e}"
    return "accepted?!"


asyncio.run(main())
```

Expected output:

```text
1. {'loop thread?': False, 'values': (42, [2, 4, 6])}
2. submit after shutdown from a thread -> ClosedError: queue is not accepting tasks
```

Line 2 now holds even while the loop is blocked, because a closed queue refuses on the calling
thread (C-SQ.7). To see C-SQ.5 itself, submit from the producer *before* `shutdown()` while the
coroutine waits with a plain `t.join()`: the script hangs forever. Kill it.

**Tests:** `tests/test_shared_queue.py` (16). Coverage is 77%: neither the closed-loop `RuntimeError`
branch nor the stopped-loop poll branch is exercised. **Drill:** M30 is caught.

### 3.10 `sync.py`: the thread-coordinated engine

[`src/osiiso/sync.py`](../src/osiiso/sync.py) · 654 lines · imports `core`, `exceptions`, `group`, `handle`, `options`, `result`

`_SyncQueue(_QueueBase[SyncTaskHandle, SyncTaskGroup])` mirrors `AsyncQueue` method for method, on
threads. It also owns the public constructor signature, which `ThreadQueue` inherits unchanged.
Review §3.8 first; the differences are all about locking.

**Lock inventory.** There is one `threading.RLock`, `_lock`, and two `Condition`s share it:

| Primitive | Guards / signals | Waited on by | Notified by |
|---|---|---|---|
| `_lock` (RLock) | `_threads`, `_waiting`, `_active`, `_later`, `_timed`, `_results`, `_outstanding`, `_publishing`, every flag | — | — |
| `_done_cond` | "idle" and "capacity freed" | `_await_idle` (run, join, shutdown, reset); a bounded `_enqueue` | `_record` (when idle, or whenever the queue is bounded); `shutdown`; `reset` |
| `_timer_cond` | the `_later` heap changed | `_timer_loop` | `_enqueue` (scheduled task); `shutdown` |
| `_shutdown_ev` (Event) | shutdown happened | infinite-mode `run()` | `shutdown` |
| per-task `_Ctl.cancel_ev` | "stop this attempt" | rate pause, retry delay, `_execute` | `_Ctl.interrupt` |

| Symbol | Notes |
|---|---|
| `_Cancelled(Exception)` | Internal cooperative-cancel signal, never user-visible |
| `_Ctl` (`cancel_ev`, `wake`, `slot`), `interrupt()` | Per-active-task control block |
| `__init__` | Public signature; `_auto_scale` class attribute sets the auto-scaling limit |
| `active_count`, `pending_count`, `stats` | Taken under the lock (a consistent snapshot) |
| `start`, `join`, `run`, `shutdown`, `__enter__`, `__exit__`, `cancel`, `reset` | Lifecycle |
| `_inside` | "Am I one of this queue's own threads?" |
| `_validate_fn`, `_worker_ctx`, `_close_worker_ctx`, `_execute` | Backend hooks |
| `_enqueue`, `_ensure_timer`, `_timer_loop` | Admission and scheduling |
| `_backlog`, `_spawn_workers`, `_worker`, `_claim`, `_attempts` | Execution |
| `_record`, `_await_idle` | Completion |
| `_cancel_task`, `_abort`, `_abort_tasks` | Cancellation |
| `_stop_workers`, `_purge_ready` | Teardown |

- [ ] **C-SY.1** House rules (I4). No task body, hook, done-callback, or `ctl.interrupt()` runs while
  `_lock` is held. Walk `_record`, `_cancel_task`, `_abort_tasks`, `_claim`, and `_spawn_workers`, and
  confirm every one releases the lock before calling out. Thread *starts* are not user code, but
  note where they happen under the lock anyway: `_ensure_timer` starts the timer thread while
  `_enqueue` holds the lock, and workers spawned from `_timer_loop` start while the timer thread
  holds it through `_timer_cond`. Everywhere else, `_spawn_workers` starts threads only after
  releasing its own acquisition.
- [ ] **C-SY.2** List the places that read state **without** the lock: `join()` (`_started`),
  `_inside()` (thread-local), `_purge_ready()` (membership in `_waiting`), `_attempts`' retry
  predicate (`_halt`), and the `closed` / `results` properties inherited from `_QueueBase`. Decide
  whether each is benign under the GIL. They are designed to be single atomic reads; R-12 covers
  free-threaded builds.
- [ ] **C-SY.3** `_enqueue`: validate; take the lock; check it accepts work; wait for capacity. A
  submitter that turns out to be one of the queue's own threads gets `QueueFullError` instead of
  blocking, and the accepting check is repeated after every wake-up. Then register in `_waiting`,
  heap-push plus `_timed.add` for a scheduled task or `_ready.put` for a ready one, and spawn workers
  **after** releasing the lock.
- [ ] **C-SY.4** `_timer_loop` holds the lock while it runs (through `_timer_cond`) and waits until
  the earliest due time. It drops entries whose id is no longer in `_timed` (withdrawn tasks), and
  exits once `_closed` is set. `_ensure_timer` restarts a dead timer thread, which matters after
  `reset()`.
- [ ] **C-SY.5** `_spawn_workers` creates `Thread` objects under the lock and starts them after
  releasing it. It **is** allowed while halted (I7; M04).
- [ ] **C-SY.6** `_worker` first sets `_local.inside`. A failing `_worker_ctx(wid)` logs,
  deregisters, and aborts the queue with `kill=True`, so a broken initializer fails loudly instead of
  leaving `run()` hanging. The loop is: get a task, claim it, run `_attempts`. `finally` closes the
  worker context and deregisters.
- [ ] **C-SY.7** `_claim` pops the task from `_waiting` and registers its `_Ctl` in `_active` **in the
  same critical section**. Explain why that closes the claim/cancel race (Q-SY.2). The branch that
  cancels an ordinary task while halting only matters in a narrow window. Drill **M20** removes it,
  and `test_claim_while_halting_cancels_only_ordinary_tasks` catches that: it holds the lock while it
  halts a freshly started queue, so the worker's claim lands exactly in that window.
- [ ] **C-SY.8** `_attempts` checks cancellation at four points: the top of the loop, during the rate
  pause (`cancel_ev.wait(pause)`), after `_execute` (a retry requires `not cancel_ev.is_set()`), and
  during the retry delay. `finally` pops the task from `_active`.
- [ ] **C-SY.9** `_record` brackets the callback phase with `_publishing` so idle waiters keep
  sleeping until callbacks return (I3). `fail_first` sets `_halt` under the lock, then calls
  `_abort_tasks(kill=False)` outside it. `_done_cond` is notified only when idle or when the queue is
  bounded. Drill **M08** narrows that to "only when idle", which makes a blocked producer wait for
  the whole queue to drain; `test_blocked_producer_wakes_when_one_slot_frees` catches it (R-03,
  fixed).
- [ ] **C-SY.10** `_await_idle`'s predicate is `_outstanding == 0 and _publishing == 0`.
- [ ] **C-SY.11** `_cancel_task` has two outcomes. An **active** task is interrupted outside the lock
  and the method returns `True`, even if the task finishes anyway. A **waiting** task is withdrawn
  from `_waiting` and `_timed`, then recorded outside the lock. Stale heap and ready entries are left
  for `_timer_loop`, `_claim`, and `_purge_ready` to skip, and withdrawing a scheduled task may
  trigger `_drop_stale_later` (C-SY.18).
- [ ] **C-SY.12** `_abort_tasks` snapshots the tasks to drop and the `_Ctl`s to interrupt under the
  lock, then records and interrupts outside it (I5: `kill`).
- [ ] **C-SY.13** `_stop_workers` sends one sentinel per worker and joins every worker **except the
  current thread**, so `cancel()` running on a worker cannot deadlock on itself.
- [ ] **C-SY.14** `cancel()`: on one of the queue's own threads (`_inside()`) it runs
  `shutdown(force=True)` on a new daemon thread and returns that thread; otherwise it shuts down
  synchronously.
- [ ] **C-SY.15** In infinite mode, `run()` waits on `_shutdown_ev.wait(timeout)`. `Event.wait(None)`
  returns `True` once the event is set, so both branches collapse into one line.
- [ ] **C-SY.16** `reset()`: refuses during a run or with live workers; aborts with `kill=True`; waits
  for idle; purges the ready queue; clears `_later` and `_timed`; creates a fresh `_shutdown_ev`;
  resets `_publishing` and state; notifies.
- [ ] **C-SY.17** The base `_worker_ctx` raises `NotImplementedError`, so every backend must say
  what per-worker state it needs. It used to be a dead default returning `None`.
- [ ] **C-SY.18** `_drop_stale_later` (lock held) rebuilds `_later` from live entries once the heap
  holds more than 64 entries and more than twice as many as `_timed`. Cancelling many far-future tasks
  therefore does not keep their entries until they come due (R-07, fixed; drill M28). `_timer_loop`
  re-reads `self._later` under the lock on every iteration, so rebinding the list is safe.

**Q-SY.1** Why is `_lock` an `RLock` and not a `Lock`? Name the re-entrant path.
**Q-SY.2** Suppose `_claim` popped from `_waiting` without the lock and registered in `_active`
separately. Describe an interleaving with `handle.cancel()` in which a task that has not started
cannot be cancelled.
**Q-SY.3** A queue with `size=10` is full and a producer is blocked. One task finishes. When does
the producer wake, and what did drill M08 reveal about the tests?
**Q-SY.4** Why is `_publishing` part of the idle predicate?

**Tests:** exercised through `test_thread_queue.py` (80) and `test_process_queue.py` (51). Coverage
is 93%. The uncovered lines include infinite-mode `run()` with a timeout, `_timer_loop`'s stale-entry
drop (the target of drill M07, which `_claim` backs up), the cancellation checks at the top of
`_attempts` and during the rate pause, a few guard raises, and `_purge_ready`'s body. **Drills:**
M04, M06, M08, M15, M20, and M28 are caught; M07 is a redundant guard and is not (§7).

### 3.11 `threadqueue.py`: reusable execution threads

[`src/osiiso/threadqueue.py`](../src/osiiso/threadqueue.py) · 244 lines · imports `sync`, `core`

Python cannot kill a thread. To keep per-task timeouts and cancellation responsive, the worker
therefore never runs the callable itself: it hands each attempt to an **execution thread** and
supervises it.

| Symbol | Notes |
|---|---|
| `_Job` | `(fn, args, box, wake)` |
| `_exec_main(jobs, ready, failure, local, initializer, initargs)` | Execution-thread body |
| `_run_job(fn, args, box, wake)` | Run one attempt; box its value or exception |
| `_Executor` | One worker's execution thread, reused across attempts |
| `_Executor._spawn`, `submit`, `abandon`, `close` | Lifecycle of the thread |
| `ThreadQueue(_SyncQueue)` | No `__init__`; docstring documents the constructor |
| `_validate_fn`, `_worker_ctx`, `_close_worker_ctx`, `_execute` | Backend hooks |

- [ ] **C-TQ.1** `_exec_main` sets `local.inside`, then runs the initializer **once, in this
  thread**, so thread-local state it creates reaches every task on the thread. It serves jobs with
  `iter(jobs.get, None)`, and `del job` releases the finished job before blocking, so an idle thread
  does not pin the last task's arguments or result.
- [ ] **C-TQ.2** `_run_job` catches `BaseException` from the task and always sets `wake`.
- [ ] **C-TQ.3** `_Executor._spawn` waits for the initializer and re-raises its exception in the
  worker thread. `submit` lazily starts a replacement if the previous thread was retired. `abandon`
  puts `None` and forgets the thread: it exits after its current job. `close` joins only a thread
  that was *not* abandoned, which is idle and therefore exits at once.
- [ ] **C-TQ.4** `_validate_fn` rejects awaitables and async callables: coroutine functions,
  partials of them, and objects whose `__call__` is `async def` (`_is_async_callable`). Such an
  object used to "succeed" with an un-awaited coroutine as its value (R-16, fixed; drill M27).
- [ ] **C-TQ.5** `_execute` builds a fresh `wake` and `box` per attempt and publishes `ctl.wake`
  **before** re-checking `cancel_ev`, which closes the race with an interrupt that fired earlier. If
  a replacement thread's initializer raises, the queue is aborted (as at startup) and the error is
  re-raised as this attempt's failure. The supervisor loop checks in this order: box, then cancel
  (abandon), then dead thread (abandon), then deadline (abandon; `TimeoutError`), then
  `wake.wait(remaining)`. There is no polling.
- [ ] **C-TQ.6** An abandoned attempt keeps running on its retired thread until the callable
  returns, so threads accumulate while abandoned work is outstanding. That is inherent (Python cannot
  stop a thread), and the class docstring and reference page now say so (R-08; P11).
- [ ] **C-TQ.7** There is no `__init__`: the constructor, including `initializer` and `initargs`, is
  `_SyncQueue.__init__`, and the auto-scaling limit comes from `_auto_scale = (4, 4)`.

**Q-TQ.1** Why a fresh `wake` event and `box` per attempt, rather than one pair per executor?
**Q-TQ.2** What guarantees that thread-local state from the initializer is visible to every task,
including one that runs after a timeout?
**Q-TQ.3** A task times out. Trace what happens to its thread, to the worker, and to the next task's
thread.

#### Probe P6: ThreadQueue behaviour

```python
import asyncio
import queue
import threading
import time

from osiiso import ThreadQueue

local = threading.local()


def init(tag):
    local.tag = tag


def whoami():
    return threading.get_ident(), threading.current_thread().name, getattr(local, "tag", None)


with ThreadQueue(workers=1, initializer=init, initargs=("db",)) as q:
    a, a2 = q.submit(whoami), q.submit(whoami)
    stuck = q.submit(time.sleep, 1, timeout=0.05)
    b = q.submit(whoami)
    q.run()
print("1.", "same thread reused:", a.value()[0] == a2.value()[0], "| names:", a.value()[1], b.value()[1])
print("2.", "timeout ->", type(stuck.exception()).__name__, "| next task on a fresh thread:", a.value()[0] != b.value()[0],
      "| initializer ran there too:", b.value()[2])

q = ThreadQueue(workers=1, size=1)


def reenter():
    q.submit(time.sleep, 0)


h = q.submit(reenter)
q.run()
print("3.", "task submitting into its own full queue ->", type(h.exception()).__name__)

q2 = ThreadQueue(workers=1)
handoff = queue.Queue()
q2.submit(lambda: handoff.put(q2.cancel()))
q2.start()
shutdown_thread = handoff.get(timeout=5)  # not handle.wait(): the forced shutdown cancels this very task
shutdown_thread.join(5)
print("4.", "queue.cancel() from inside a task returns a", type(shutdown_thread).__name__, "| closed =", q2.closed)

q3 = ThreadQueue(workers=1)
s = q3.submit(time.sleep, 0, delay=60)
before = q3.stats["scheduled"]
print("5.", "scheduled before/after cancel:", before, s.cancel(), q3.stats["scheduled"], s.status)
q3.shutdown()

try:
    ThreadQueue().submit(asyncio.sleep, 0)
except TypeError as e:
    print("6.", "TypeError:", e)
```

Expected output:

```text
1. same thread reused: True | names: osiiso-exec-1 osiiso-exec-1
2. timeout -> TimeoutError | next task on a fresh thread: True | initializer ran there too: db
3. task submitting into its own full queue -> QueueFullError
4. queue.cancel() from inside a task returns a Thread | closed = True
5. scheduled before/after cancel: 1 True 0 cancelled
6. TypeError: thread tasks must be sync callables, not coroutine functions — use AsyncQueue for async work
```

Line 4 uses a queue hand-off rather than `handle.wait()`. The forced shutdown cancels the very task
that requested it, so its handle can resolve before the task body hands the thread back. That was
exactly the race behind R-24.

Line 1 shows both threads carry the *name* `osiiso-exec-1`, while line 2 shows they are different
threads: a replacement inherits the worker's name.

**Tests:** `tests/test_thread_queue.py` (80). Coverage is 96%. **Untested paths:** the dead-thread
branch (belt and braces; the execution thread catches everything) and the cancel re-check just
after `ctl.wake` is published. A replacement thread's failing initializer is now tested.
**Drills:** M09 (execution threads no longer mark themselves `inside`) makes
`test_reentrant_submit_fails_instead_of_deadlocking` deadlock. The 120 s per-test timeout (R-17)
turns that into a red build instead of a hung one. M27 (async callable objects) is caught too.

### 3.12 `processqueue.py`: the persistent subprocess pool

[`src/osiiso/processqueue.py`](../src/osiiso/processqueue.py) · 384 lines · imports `sync`, `core`, `handle`, `result`

Each worker thread is a *coordinator* that owns one long-lived subprocess and a duplex pipe. Tasks
are pickled over the pipe, and results come back the same way. Timeouts and cancellation terminate
the subprocess, because that is the only reliable way to stop native code, and the slot is
respawned for the next task.

| Symbol | Runs in | Notes |
|---|---|---|
| `_run_callable(fn, args)` | child | Coroutine functions run with `asyncio.run` |
| `_await(awaitable)` | child | Adapts an arbitrary awaitable for `asyncio.run` |
| `_send_safe(conn, payload)` | child | Falls back to an error frame if the result will not pickle |
| `_pool_main(conn, initializer, initargs)` | child | Serve loop |
| `_Slot` | parent | `ensure`, `terminate`, `reap`, `close`, `_close_locked`; `stale` flag |
| `ProcessQueue(_SyncQueue)` | parent | Explicit `__init__` (adds `context`); `_auto_scale = (1, 1)` |
| `_validate_fn`, `_worker_ctx`, `_close_worker_ctx` | parent | Hooks |
| `_execute`, `_exchange` | parent | One attempt over the pipe |

- [ ] **C-PQ.1** `_pool_main` ignores `SIGINT`. If the initializer fails, it sends an error frame
  and exits. On `recv`: `EOFError` / `OSError` means the parent is gone, so it exits; any **other**
  exception means a frame arrived but would not unpickle, so it reports that and keeps serving
  (frames are length-prefixed, so the stream stays in sync). `None` is the graceful stop message.
- [ ] **C-PQ.2** `_send_safe` turns an unpicklable result into
  `RuntimeError("task result could not be pickled: …")` and swallows a failure to send even that, so
  the parent is never left waiting because of serialisation.
- [ ] **C-PQ.3** `_Slot.ensure()` spawns under the slot lock and closes the parent's copy of the child
  end. Without that, the parent would never see EOF when the child dies. If `start()` fails, both
  pipe ends are closed.
- [ ] **C-PQ.4** `terminate()` marks the slot `stale` before terminating, and `ensure()` respawns a
  stale slot even if the process still reports alive. Termination is asynchronous, so this is what
  prevents handing the next task to a dying process.
- [ ] **C-PQ.5** `reap()` joins for up to 2 s, then escalates to `kill()`; `_close_locked(graceful)`
  escalates from stop message to join, terminate, and kill. Processes are daemonic, so an
  unexpected parent death does not orphan them, and task code cannot spawn multiprocessing children.
- [ ] **C-PQ.6** `ProcessQueue.__init__` repeats the full public signature plus `context`, which
  defaults to `multiprocessing.get_context()`. That is `spawn` on Windows and macOS; on Linux the
  default is `fork` up to 3.13 and `forkserver` from 3.14. `_worker_ctx(wid)` returns a lazily
  spawned slot, so the initializer runs in the **child**, not the coordinator. The pool persists
  for one run: a finite `run()` stops its workers, which closes their subprocesses, and the module
  docstring and reference page now say so (R-19; P12 L1).
- [ ] **C-PQ.7** `_validate_fn` rejects only bare awaitables. Lambdas and closures fail later, when
  `conn.send` pickles them, and the task records a `PicklingError` (P7 line 5).
- [ ] **C-PQ.8** `_execute` publishes `ctl.slot` for the duration of the attempt and **clears it in
  `finally`**, so an interrupt arriving during a retry delay cannot terminate the idle process.
- [ ] **C-PQ.9** `_exchange`: re-check cancellation, then send. An `OSError` from `send` is swallowed,
  so the wait can report the real reason (typically a failed initializer). It then waits on
  `[conn, proc.sentinel]` with the deadline:
    - `conn` ready: a clean reply is the verdict. A failed `recv` means reap, then `_Cancelled` or
      `RuntimeError("worker process died (exit code N)")`.
    - sentinel ready: the same reap-then-classify logic.
    - neither: the deadline passed, so terminate, reap, and raise `TimeoutError`.
- [ ] **C-PQ.10** Two **independent** guards stop a late interrupt from poisoning the next task:
  clearing `ctl.slot` (C-PQ.8) and the stale mark (C-PQ.4). Drill M10 removes only the first and the
  suite stays green; M11 removes both and `test_cancel_during_retry_delay_does_not_poison_the_next_task`
  fails with `worker process died (exit code -15)`.

**Q-PQ.1** Why must the parent close its copy of the child end right after `proc.start()`?
**Q-PQ.2** Name the two guards in C-PQ.10, and explain why drill M10 alone does not break anything.
**Q-PQ.3** What does a caller see if a task's *return value* cannot be pickled? What if the
*callable* cannot be pickled?

#### Probe P7: ProcessQueue (save it as a file; it needs the `__main__` guard)

```python
import os
import time

from osiiso import ProcessQueue


def pid(_=None):
    return os.getpid()


def crash():
    os._exit(13)


def unpicklable_result():
    return lambda: 0


def slow():
    time.sleep(5)


async def acoro(x):
    return x + 1


if __name__ == "__main__":
    with ProcessQueue(workers=1) as q:
        pids = q.map(pid, range(3))
        q.run()
        first = pids[0].value()
        print("1.", "one subprocess served all three:", len({h.value() for h in pids}) == 1, "| not the parent:", first != os.getpid())
        t = q.submit(slow, timeout=0.5)
        after = q.submit(pid)
        q.run()
        print("2.", "timeout ->", type(t.exception()).__name__, "| respawned:", after.value() != first)
        c = q.submit(crash)
        q.run()
        print("3.", "hard crash ->", c.exception())
        u = q.submit(unpicklable_result)
        q.run()
        print("4.", "unpicklable result ->", u.exception())
        lam = q.submit(lambda: 0)
        q.run()
        print("5.", "lambda task ->", type(lam.exception()).__name__)
        co = q.submit(acoro, 1)
        q.run()
        print("6.", "coroutine function in subprocess ->", co.value())
    pending = acoro(1)
    try:
        ProcessQueue().submit(pending)
    except TypeError as e:
        print("7.", "TypeError:", e)
    finally:
        pending.close()  # a rejected coroutine still belongs to the caller
```

Expected output (line 4's detail text comes from `pickle` and may differ between Python versions):

```text
1. one subprocess served all three: True | not the parent: True
2. timeout -> TimeoutError | respawned: True
3. hard crash -> worker process died (exit code 13)
4. unpicklable result -> task result could not be pickled: Can't get local object 'unpicklable_result.<locals>.<lambda>'
5. lambda task -> PicklingError
6. coroutine function in subprocess -> 2
7. TypeError: process tasks must be callable, not awaitable
```

**Tests:** `tests/test_process_queue.py` (51). Coverage is 64%, and the number is misleading:
everything under `_pool_main` runs **in the child**, which `coverage` does not measure without
subprocess configuration. The genuinely uncovered parent-side paths are spawn failure, the `reap` /
`close` escalation to `terminate` / `kill`, a cancel landing between `ensure()` and `send`, `send`
raising `OSError`, and the sentinel-first branch (a crashed child is normally noticed through EOF on
`conn` first). **Drills:** M10 (not caught, as designed) and M11 (caught).

### 3.13 `shortcuts.py`: `amap`, `tmap`, `pmap`

[`src/osiiso/shortcuts.py`](../src/osiiso/shortcuts.py) · 108 lines

| Symbol | Notes |
|---|---|
| `amap` | `async with AsyncQueue(...)` → `group` → `run(timeout)` → `await grp.values()` |
| `tmap` | The same over `ThreadQueue` |
| `pmap` | The same over `ProcessQueue`, forwarding `context`, `initializer`, `initargs` |

- [ ] **C-SC.1** All three return `group.values()`, which is ordered and all-or-raise: any failed or
  cancelled task raises `ExecutionError`, and a run timeout cancels the remaining tasks, which then
  raise too.
- [ ] **C-SC.2** The context manager guarantees cleanup even when `values()` raises. With an error
  inside the block, `__exit__` force-cancels.
- [ ] **C-SC.3** `checkpoint`, `key`, and `namespace` pass through to `group()`, so restored inputs
  come back in place.
- [ ] **C-SC.4** Only `workers` and `rate` (plus `pmap`'s process arguments) are forwarded to the
  queue; `size`, `fail_policy`, and `burst` are not configurable here. This is deliberate
  simplicity, so confirm the docs say so.

**Q-SC.1** On a resumed run, why do the shortcuts still return values for restored inputs, even
though those inputs are absent from the run's `RunSummary`?

### 3.14 `loop.py`: `run()` with optional uvloop

[`src/osiiso/loop.py`](../src/osiiso/loop.py) · 56 lines

| Symbol | Notes |
|---|---|
| `_uvloop_available` | Module-level cache (tests patch it) |
| `_check_uvloop()` | Import once, cache the answer |
| `run[T](coro, *, use_uvloop=None, debug=False)` | `asyncio.run(coro, loop_factory=...)` |

- [ ] **C-LP.1** No global event-loop policy is touched: uvloop is selected through
  `loop_factory`. Event-loop policies are deprecated from Python 3.14.
- [ ] **C-LP.2** `use_uvloop=True` without uvloop installed raises `ImportError` **before** `coro` is
  used, so the caller must close the coroutine (P9 does).
- [ ] **C-LP.3** uvloop is not available on Windows, so lines 53–55 are only reachable on Linux and
  macOS. They are uncovered on the Windows snapshot, and CI's Linux and macOS jobs do not install
  the `uvloop` extra either.

#### Probe P9: `run()` and the shortcuts

```python
import asyncio

import osiiso
from osiiso import ExecutionError


async def hello():
    return "ran on the stdlib loop"


def shout(s):
    if s == "!":
        raise ValueError("no")
    return s.upper()


async def ashout(s):
    return shout(s)


print("1.", osiiso.run(hello(), use_uvloop=False))
coro = hello()
try:
    osiiso.run(coro, use_uvloop=True)
except ImportError as e:
    print("2.", "ImportError:", str(e).split(".")[0])
finally:
    coro.close()
print("3.", osiiso.tmap(shout, ["a", "b", "c"], workers=2))
print("4.", asyncio.run(osiiso.amap(ashout, ["x", "y"])))
try:
    osiiso.tmap(shout, ["a", "!"])
except ExecutionError as e:
    print("5.", "ExecutionError:", e, [r.status for r in e.results])
```

Expected output (line 2 assumes uvloop is **not** installed, which is always true on Windows):

```text
1. ran on the stdlib loop
2. ImportError: uvloop is not installed
3. ('A', 'B', 'C')
4. ('X', 'Y')
5. ExecutionError: 1 task(s) failed ['failed']
```

**Tests:** `tests/test_loop.py` (10); the shortcuts are tested in each queue's test file. Both
modules are at or near full coverage; the only gap is the uvloop branch described in C-LP.3.

### 3.15 `__init__.py`: the public surface

[`src/osiiso/__init__.py`](../src/osiiso/__init__.py) · 62 lines

- [ ] **C-INIT.1** `__all__` has exactly 22 names, each importable (§2.2 has the one-line check).
- [ ] **C-INIT.2** The module docstring's quick-start matches the real API (`work`, `process`, and
  `items` are placeholders, so it is illustrative rather than runnable).
- [ ] **C-INIT.3** `BoundTask`, `Hit`, `TaskState`, and `TaskStatus` stay unexported on purpose.
  Decide whether users ever need to name them in type annotations (for example, a function taking a
  `BoundTask`); if so, the omission is a Minor finding.

---

## 4. Cross-cutting reviews

These properties span modules, so a module-by-module read will not show them.

### 4.1 The two concurrency models side by side

| Concern | `AsyncQueue` / `SharedQueue` | `ThreadQueue` / `ProcessQueue` (`_SyncQueue`) |
|---|---|---|
| Who mutates engine state | The loop thread only (I8) | Any thread, under `_lock` |
| Cross-thread entry points | `_cancel_task` (hop), `cancel()`, `SharedQueue._marshal` | All public methods |
| Unit of cancellation | The runner `asyncio.Task` (`runner.cancel()`) | `_Ctl.interrupt()`: event, wake, subprocess terminate |
| Idle signal | `asyncio.Event` `_idle` | `_done_cond` predicate `outstanding == 0 and publishing == 0` |
| Delayed tasks | `loop.call_later` timers, or `_dormant` before start | The timer thread plus the `_later` heap and `_timed` set |
| Bounded queue when full | `QueueFullError` immediately | Blocks; `QueueFullError` only on the queue's own threads |
| Worker | Coroutine | Thread (plus an execution thread or subprocess) |

- [ ] **C-X.1** For each row, point at the code in both engines. The two engines should differ
  *only* where this table says they do.

### 4.2 State machines

Handle status (`TaskState`):

```mermaid
stateDiagram-v2
    [*] --> pending: submit
    pending --> running: _mark_running (attempt 1)
    running --> retrying: exception and retries left
    retrying --> running: next attempt
    running --> succeeded
    running --> failed
    running --> cancelled: runner.cancel / ctl.interrupt
    retrying --> cancelled
    pending --> cancelled: withdraw / abort / halting claim
    succeeded --> [*]
    failed --> [*]
    cancelled --> [*]
```

A restored-from-checkpoint handle goes straight from construction to `succeeded` with
`attempts == 0`.

Queue lifecycle flags:

| Flag | Meaning | Set by | Cleared by |
|---|---|---|---|
| `_accepting` | `submit` allowed | construction, `reset` | `shutdown`, `cancel` |
| `_halt` | Ordinary queued tasks are cancelled instead of run; retries suppressed; submission refused | `_abort` (timeout, `fail_first`, force), graceful shutdown after draining | `start()`, the end of `run()`, `reset` |
| `_closed` | Terminal state; `start()` raises | `shutdown`, `cancel` | `reset` |
| `_started` | Workers exist or may be spawned | `start` | `_stop_workers` |
| `_running` | A `run()` is in flight | `run` entry | `run`'s `finally` |
| `_timed_out` | This run hit its deadline | `run`'s timeout path | `run`'s `finally` (after the summary reads it) |

- [ ] **C-X.2** For each cell, find the assignment in **both** engines.
- [ ] **C-X.3** `_halt` is *not* "stop spawning" (I7). Confirm that exactly four places read it, in
  each engine: `_check_accepting`, the claim step, the retry predicate, and `_record`'s `fail_first`
  guard (which stops an abort from recursing).

### 4.3 Cancellation and `must_complete`

| Event | Ordinary task | `must_complete` task | Evidence |
|---|---|---|---|
| Graceful `shutdown()` or clean context exit | Runs to completion | Runs to completion | `TestDrainOnExit` |
| Run timeout, `on_timeout="complete"` | Cancelled | Runs to completion | P4 line 4; `TestMustComplete` |
| Run timeout, `on_timeout="cancel"` | Cancelled | Cancelled | P4 line 4; `TestOnTimeoutCancel` |
| A `fail_first` failure | Cancelled | Spared (`kill=False`) | P4 line 3; `TestFailFirstMustComplete`; M15 |
| `handle.cancel()` / `group.cancel()` | Cancelled | Cancelled (explicit always wins) | P4 line 11 |
| `shutdown(force=True)` / `queue.cancel()` | Cancelled | Cancelled | `TestCancelMethod` |

How each backend cancels:

| | Waiting (queued or scheduled) | Running |
|---|---|---|
| `AsyncQueue` | Withdraw from `_waiting` (cancel the timer if any) and record; the ready entry goes stale | `runner.cancel()`; recorded by `_attempts`, or by the worker's `finally` if the runner never started |
| `ThreadQueue` | Withdraw from `_waiting` / `_timed` and record; heap and ready entries go stale | `ctl.interrupt()`; the supervisor raises `_Cancelled`; the execution thread is abandoned and replaced |
| `ProcessQueue` | Same as thread | `ctl.interrupt()` also terminates the subprocess (marking the slot stale); it is reaped and respawned |

- [ ] **C-X.4** Mechanically, the whole `must_complete` matrix is one parameter: every abort path is
  `kill: bool`. Find every call to `_abort` and `_abort_tasks` and check its `kill` value against the
  matrix.

### 4.4 Time: timeouts, retries, and the rate gate

- The **per-attempt** timeout is `TaskOptions.timeout`. It applies to each attempt separately, and
  retry delays are not counted against it.
- The **per-run** timeout is `run(timeout=…)` or the queue default. On expiry the queue aborts
  according to `on_timeout`, and the summary has `timed_out=True`.
- The first retry waits `retry_delay`, and each later one multiplies the delay by `backoff`. Retries
  happen only for `Exception` subclasses, never for `BaseException`, and never while halted unless
  the task is `must_complete`.
- The rate gate is **per attempt** and queue-wide: retries consume slots. Sleeping on the gate is
  cancellable.
- `TaskResult.duration` runs from the first attempt's start to completion, so it includes retries,
  backoff, and gate pauses.
- The only wall-clock input is `run_at`; everything else uses `time.perf_counter()`.

- [ ] **C-X.5** Confirm these five statements in both `_attempts` implementations.

### 4.5 Error containment: where user code runs, and what happens when it raises

| User code | Runs on | If it raises |
|---|---|---|
| Task body | Runner (async), execution thread (thread), child process | `Exception`: failure, retried if eligible. `BaseException` other than `CancelledError`: failure with no retry. `CancelledError` in async means cancellation. |
| `on_start`, `on_retry`, `on_complete` | The worker, or whatever thread records | Logged on `osiiso` by `_emit` and swallowed |
| Done-callbacks | Whatever thread or loop resolves the handle | Logged on `osiiso.handle` and swallowed |
| `ThreadQueue` initializer | The execution thread | The queue aborts: every task is cancelled, and a respawn-time failure fails that attempt too |
| `ProcessQueue` initializer | The child | The task that triggered the spawn fails with the initializer's exception; the next task respawns and tries again |
| `key=` function | The submitting thread | Propagates out of `map()` / `group()`. In the checkpoint path nothing has been submitted yet, because all keys are derived first |
| Checkpoint encoder | The resolving thread (inside `_watch`) | Logged; not recorded, so the input runs again |
| Checkpoint decoder | The submitting thread (inside `lookup`) | Logged; the row is ignored, so the input runs again |

- [ ] **C-X.6** For every row, find the `try` that implements it.

### 4.6 Resource lifetimes

| Resource | Created | Released | Verified by |
|---|---|---|---|
| Async worker task | `_spawn_workers` | Sentinel in `_stop_workers` (end of a finite run, timeout, shutdown) | `stats["workers"]` |
| Async runner task | Per task, in `_worker` | When the attempt loop ends | — |
| Loop timer | `_arm` | Fires, or is cancelled by `_withdraw` | P4 line 9 |
| `to_thread` thread (async sync-callable) | Default executor | When the callable returns, even after a timeout (R-10) | — |
| Sync worker thread | `_spawn_workers` | Sentinel, then joined in `_stop_workers` | — |
| Sync timer thread | First scheduled submission | Exits after `shutdown()`; **survives `run()`** | P12 below |
| Thread execution thread | `_worker_ctx`, and again after each abandonment | Joined on worker exit, unless abandoned (then it exits when its callable returns) | P6; P11 |
| Subprocess | Lazily, on the first attempt per worker | Closed when the worker exits, which is **the end of every finite run** (documented; R-19) | P12 below |
| SQLite connection | `Checkpoint()` | `close()` / `__exit__` | P8 line 8 |

#### Probe P12: lifetimes (save as a file; it needs the `__main__` guard)

```python
import os
import threading
import time

from osiiso import ProcessQueue, ThreadQueue


def pid():
    return os.getpid()


if __name__ == "__main__":
    q = ProcessQueue(workers=1)
    a = q.submit(pid); q.run()
    b = q.submit(pid); q.run()
    print("L1.", "same subprocess across two run() calls:", a.value() == b.value())
    q.shutdown()

    t = ThreadQueue(workers=1)
    t.submit(time.sleep, 0, delay=0.01)
    t.run()
    alive = any(th.name == "osiiso-timer" for th in threading.enumerate())
    t.shutdown()
    time.sleep(0.5)  # the timer thread exits asynchronously once notified
    gone = not any(th.name == "osiiso-timer" for th in threading.enumerate())
    print("L2.", "timer thread alive after run():", alive, "| gone after shutdown():", gone)

    t = ThreadQueue(workers=1, mode="infinite")
    t.start()
    for i in range(1000):
        t.submit(pow, i, 2)
    t.join()
    print("L3.", "infinite queue retains results until clear_results():", len(t.results))
    t.clear_results()
    print("L3.", "after clear_results():", len(t.results))
    t.shutdown()
```

Expected output:

```text
L1. same subprocess across two run() calls: False
L2. timer thread alive after run(): True | gone after shutdown(): True
L3. infinite queue retains results until clear_results(): 1000
L3. after clear_results(): 0
```

L1 matters for performance. "Persistent pool" means persistent *within a run*, so code that calls
`run()` in a loop pays the process spawn cost on every iteration (R-19).

### 4.7 Memory retention

- [ ] **C-X.7** `_results` grows without bound until `clear_results()` or `reset()`. A long-lived
  infinite-mode service must clear it periodically (P12 L3; R-18). The queue docstrings and the
  `AsyncQueue` reference page now say so.
- [ ] **C-X.8** Stale entries: a cancelled scheduled task's `_later` entry stays until it comes due
  *or* until `_drop_stale_later` rebuilds the heap, which it does once stale entries outnumber live
  ones and the heap holds more than 64. `stats["scheduled"]` is always correct (P11; R-07, fixed).
- [ ] **C-X.9** Every handle holds `cancel_fn`, a bound method of its queue, so a live handle keeps
  its queue alive. Queues do not keep handles alive after completion, because `_results` holds
  `TaskResult`s, not handles.
- [ ] **C-X.10** An idle ThreadQueue execution thread releases its last job (`del job` in
  `_exec_main`), so it does not pin task arguments or results.

### 4.8 Complexity and performance

| Operation | Cost | Where |
|---|---|---|
| `submit` | O(log n) heap push + O(1) dict insert | both `_enqueue` |
| Cancel a waiting task | **O(1)** (withdraw; the queue entry goes stale). Sync scheduled tasks occasionally trigger an O(n) heap rebuild, amortised O(1) | `_cancel_local`, `_cancel_task`, `_drop_stale_later` |
| Cancel a running task | O(1) plus the backend's interrupt cost | |
| `_abort` | O(waiting + active) | |
| Worker dequeue | O(log n), plus skipping stale entries | |
| `stats`, `pending_count` | O(1) | |
| `_purge_ready` | O(n log n), once per stop or reset | |
| Checkpointed fan-out | One `SELECT` per 500 keys at submission; one `INSERT` per success | `Checkpoint.lookup`, `record` |

Reference numbers from the snapshot machine, for orders of magnitude only:

| Benchmark | Result |
|---|---|
| `group.cancel()` on 5,000 queued tasks | ≈ 0.07–0.08 s (the O(n²) predecessor took 47–69 s) |
| `tmap` over 20,000 no-op tasks, 1 worker | ≈ 0.7 s (≈ 36 µs per task) |
| `tmap` over 20,000 no-op tasks, 8 workers | ≈ 1.5–1.8 s (GIL contention dominates zero-work tasks) |
| `amap` over 20,000 no-op coroutines, 8 workers | ≈ 0.5 s |
| Awaiting 20,000 handles one by one | ≈ 0.5 s |

- [ ] **C-X.11** Reproduce at least the cancellation benchmark. The regression tests
  `test_bulk_cancel_of_queued_tasks_is_linear` assert 20,000 cancels finish in under 2 s.

### 4.9 Platform notes

- [ ] **C-X.12** Windows and macOS default to the `spawn` start method, so task callables must be
  importable, and scripts need an `if __name__ == "__main__":` guard (P7, P12). Linux defaults to
  `fork` up to 3.13 and `forkserver` from 3.14. CI runs all three operating systems on 3.13 and 3.14.
- [ ] **C-X.13** uvloop is unavailable on Windows and not installed in CI (C-LP.3).
- [ ] **C-X.14** Free-threaded CPython (3.13t / 3.14t) has not been evaluated (R-12), and
  `docs/installation.md` now says so. The lock-free reads in C-SY.2 and C-HND.12 are the places to
  start.

---

## 5. Test-suite review

### 5.1 Inventory (450 tests)

| File | Tests | Focus |
|---|---|---|
| `test_async_queue.py` | 97 | AsyncQueue end to end, lifecycle regressions, engine regressions, review findings, `amap` |
| `test_thread_queue.py` | 80 | The same matrix for ThreadQueue, plus bounded blocking, the initializer, execution-thread reuse, `iter_completed`, `tmap` |
| `test_checkpoint.py` | 53 | The store, keys, resume, group forms, all three backends, review findings |
| `test_process_queue.py` | 51 | Pool reuse, crash recovery, the child initializer, unpicklable results, a slot poisoned by a late interrupt, `pmap` |
| `test_handle.py` | 47 | Handle units driven by hand, including cross-thread and cross-loop resolution |
| `test_options.py` | 30 | `TaskOptions` (including priority validation), `resolve_opts` |
| `test_result.py` | 26 | `TaskResult`, `RunSummary`, `make_result` |
| `test_group.py` | 21 | Group units driven by hand |
| `test_exceptions.py` | 17 | The hierarchy and `ExecutionError` messages |
| `test_shared_queue.py` | 16 | Same-thread use, cross-thread use, background loops, error propagation, the closed-queue short-circuit |
| `test_loop.py` | 10 | `run()`, uvloop selection, the cache |
| `test_examples.py` | 2 | Both examples, run end to end in fresh interpreters (the showcase twice, to prove it resumes) |

- [ ] **C-T.1** Every task function in `test_process_queue.py` is module-level, which spawn pickling
  requires. Check that nothing added later breaks that.
- [ ] **C-T.2** `asyncio_mode = "auto"`: async tests need no decorator. Check that no async test is
  accidentally sync.
- [ ] **C-T.3** Each `TestReviewFindings` test exists to guard one fix. Confirm that it fails when the
  fix is reverted: drills M21–M30 automate this for the fixes, and M05, M06, M08, M14, and M20 for
  the earlier test gaps.
- [ ] **C-T.4** `test_examples.py` asserts only deterministic output lines. Confirm it asserts
  nothing whose order depends on timing (`as_completed`, rate-limit spreads, durations).

### 5.2 Coverage (branch coverage, snapshot)

| Module | Stmts | Cover | What the missing lines are |
|---|---|---|---|
| `asyncqueue.py` | 312 | 90% | See the list at the end of §3.8 |
| `checkpoint.py` | 117 | 99% | `__repr__` on a closed store |
| `core.py` | 272 | 97% | Abstract raises, `_never_cancels`, `_is_async_callable`'s non-callable branch, `BoundTask.__name__` / `__repr__` |
| `group.py` | 68 | 96% | Leftover-future cancellation; `__repr__` |
| `handle.py` | 163 | 97% | `__repr__`, a narrow race path, the closing-loop branch |
| `loop.py` | 21 | 89% | The uvloop import (not on Windows) |
| `processqueue.py` | 186 | 64% | Mostly child-side code, which coverage cannot see; see §3.12 |
| `sharedqueue.py` | 37 | 77% | Closed-loop and stopped-loop branches of `_marshal` |
| `sync.py` | 377 | 93% | See §3.10 |
| `threadqueue.py` | 106 | 96% | The dead-thread branch and one cancel re-check |
| `exceptions`, `options`, `result`, `shortcuts`, `__init__` | — | 100% | — |
| **Total** | 1,848 | **92%** | The CI gate is 85% |

### 5.3 What the drills say about the tests

The suite catches 27 of the 30 drills (§7). The 3 it does not catch are deliberate: M07 and M10 target guards that another guard backs up (the claim step, and the stale mark), and M17 removes an optimisation without changing behaviour. Before the review fixes, five further drills (M05, M06, M08, M14, M20) passed the whole suite; each is now caught by a test written for it.

### 5.4 Timing-sensitive tests

Lower-bound assertions (`elapsed >= x`) are robust, because sleeps only ever run long. Upper bounds
are the flaky kind on a loaded CI runner, so each remaining one now leaves a wide margin between a
working and a broken implementation:

| Test | Assertion | Broken implementation |
|---|---|---|
| `test_async_queue.py::TestRateLimit::test_burst_allows_initial_batch` | 4 starts within 1.0 s (`rate=1, burst=4`) | Without the burst they span 3 s |
| `test_async_queue.py::TestEngineRegressions::test_bulk_cancel_of_queued_tasks_is_linear` | 20,000 cancels in under 10 s | The old quadratic drain took minutes |
| `test_thread_queue.py::TestEngineRegressions::test_bulk_cancel_of_queued_tasks_is_linear` | 20,000 cancels in under 10 s | The same |

`test_cancel_from_own_task_does_not_deadlock` used to fail about 8% of the time because of a race in
the test (R-24). It now waits for a queue hand-off instead of the task's handle, and passed 300 runs
out of 300 on the snapshot machine.

The lower-bound tests are `TestScheduling`, `TestRetryMechanics`, `TestRunAtScheduling`, and
`TestRateLimit::test_rate_spaces_attempts` in both queue files; `TestSchedulerNonBlocking` (async);
`TestBoundedQueue::test_submit_blocks_until_space` (thread); and `TestSchedulingProcess` (process).
The waits in `TestReviewFindings` (for example `admitted.wait(5)`) are safety nets that only expire
when the code is broken; they do not measure speed.

### 5.5 Tests added in response to the review, and what is still worth adding

Added, each verified to fail when its fix is reverted:

| Finding | Tests |
|---|---|
| I1 (R-02) | `test_cancelled_while_queued_never_runs_its_body` (both engines) |
| I3 (R-03) | `test_join_waits_for_work_submitted_by_a_done_callback` (both engines), `test_blocked_producer_wakes_when_one_slot_frees` |
| M20 window | `test_claim_while_halting_cancels_only_ordinary_tasks` |
| R-20 | `test_run_fail_policy_override_applies_to_that_run_only` (both engines) |
| R-22 | `test_replacement_thread_initializer_failure_aborts_the_queue` |
| R-01 | `TestPriorityValidation` (9 cases), `test_non_numeric_priority_is_rejected_and_the_queue_stays_usable` |
| R-05, R-11, R-13, R-25 | `TestReviewFindings` in `test_checkpoint.py` |
| R-06 | `test_bounded_map_is_all_or_nothing`, `test_bounded_group_is_all_or_nothing`, `test_bounded_async_batch_counts_only_inputs_that_will_run` |
| R-07, R-09, R-16 | `test_cancelled_far_future_tasks_do_not_accumulate`, `test_generated_group_ids_stay_unique_across_reset`, the two `async_callable_object` tests |
| R-04 | `test_closed_queue_refuses_a_foreign_submit_without_the_loop` |

Still worth adding:

1. A stress test that races `handle.cancel()` against a worker's claim many times, in the sync
   engine, to back up C-SY.7 statistically.
2. Subprocess coverage (`coverage`'s `parallel` / `concurrency = multiprocessing` settings), so
   `_pool_main` and friends stop counting as uncovered.
3. A free-threaded CI job, once R-12 has been evaluated.

---

## 6. Tooling, packaging, CI, and docs

- [ ] **C-TOOL.1** `pyproject.toml`: setuptools with a `src` layout; `py.typed` ships as package
  data; zero runtime dependencies; `requires-python >=3.13`; classifiers name 3.13 and 3.14; extras
  are `uvloop`, `docs`, and `dev`.
- [ ] **C-TOOL.2** Ruff: line length 140, rules `B, E, F, I, UP`, and the formatter's
  `skip-magic-trailing-comma`. mypy checks `src` and `examples` with `check_untyped_defs` (not `strict`; decide
  whether it should be). Coverage uses branch mode with `fail_under = 85`. pytest runs with
  `asyncio_mode = "auto"` and a 120 s per-test `timeout` from `pytest-timeout`, a dev dependency, so
  a deadlock regression cannot hang CI. On Linux and macOS the plugin's signal method fails just the
  hung test. On Windows it uses the thread method, which dumps every stack and ends the whole run at
  the first timeout: still a red build, but later tests do not run.
- [ ] **C-TOOL.3** `.github/workflows/action.yml` has three jobs. `lint` runs `ruff check`,
  `ruff format --check`, and `mypy` on 3.13. `test` runs a matrix of Ubuntu, Windows, and macOS × 3.13
  and 3.14 with `fail-fast: false` and applies the coverage gate in every cell. `docs` runs a strict
  build. A final `build` job needs `lint` and `test`.
- [ ] **C-TOOL.4** `.github/workflows/release.yml` runs on `v*` tags **and** on pushes to the
  `release` branch: test, then build plus `twine check`, then publish to PyPI through trusted
  publishing (`id-token: write`, environment `pypi`). Confirm that publishing on every push to
  `release` is intended. Re-pushing without a version bump fails at upload.
- [ ] **C-TOOL.4a** The release workflow tests on Ubuntu only, while CI tests all three operating
  systems. Decide whether a release should require the full matrix.
- [ ] **C-TOOL.5** `.github/workflows/docs.yml` deploys GitHub Pages on `master` pushes that touch
  `docs/**`, `CHANGELOG.md`, `mkdocs.yml`, the workflow, or `pyproject.toml`. The API reference is
  hand-written Markdown, not generated from docstrings, so the reference pages must be kept in sync
  by hand. Spot-check three signatures in `docs/reference/` against the source.
- [ ] **C-TOOL.6** `docs/internals.md` is the author's narrative. Verify at least §1 (the
  invariants), §7 (the async engine), and §9 (ThreadQueue) against the code. Two statements are
  known to be wrong: R-05 and R-21.
- [ ] **C-TOOL.7** `CHANGELOG.md` `[Unreleased]` should describe every behaviour change you found in
  the code. Its *Compatibility* subsection is the list a user upgrading from 1.1.x reads.
- [ ] **C-TOOL.8** The examples cannot drift silently. `docs/examples/*.md` include their code from
  `examples/` through `pymdownx.snippets`, whose `check_paths: true` fails the strict build if a
  file moves; the Hacker News excerpts are marked with `--8<--` comments in the source.
  `tests/test_examples.py` runs both examples, and mypy type-checks them. Confirm that each code
  block on the two example pages comes from an include rather than a hand-made copy.

---

## 7. Mutation drill catalogue (all 30 verified)

Each drill replaces one exact code fragment in a scratch copy and runs the full suite. Appendix C
contains the runner, with the exact before and after text for every drill. M01–M20 break guards in
the original design; M21–M30 revert the review fixes one at a time, so they double as proof that
each fix is guarded. Drills measure the unit suite, so the runner skips `tests/test_examples.py`
(its scratch copy has no `examples/` directory anyway).

| ID | File | Mutation | Verified outcome |
|---|---|---|---|
| M01 | `core.py` | `_callable_name` stops looking through functools.partial | **Caught**: `test_mapping_entries_are_named_after_the_function` (async), `test_map_namespace_looks_through_partials` (checkpoint), `test_mapping_entries_are_named_after_the_function` (thread) |
| M02 | `asyncqueue.py` | `AsyncQueue._worker` loses its supervisor record in `finally` | **Caught**: `test_cancel_right_after_dequeue_does_not_hang` (async), `test_fail_first_with_sibling_runner_does_not_hang` (async) |
| M03 | `asyncqueue.py` | `AsyncQueue._spawn_workers` refuses to spawn while halted | **Caught**: `test_timeout_runs_delayed_must_complete_with_auto_workers` (async) |
| M04 | `sync.py` | `_SyncQueue._spawn_workers` refuses to spawn while halted | **Caught**: `test_timeout_runs_delayed_must_complete_with_auto_workers` (thread) |
| M05 | `asyncqueue.py` | `AsyncQueue._worker` runs stale (withdrawn) ready entries | **Caught**: `test_cancelled_while_queued_never_runs_its_body` (async) |
| M06 | `sync.py` | `_SyncQueue._claim` runs stale (withdrawn) ready entries | **Caught**: `test_cancelled_while_queued_never_runs_its_body` (thread) |
| M07 | `sync.py` | `_SyncQueue._timer_loop` releases withdrawn scheduled tasks too | Not caught, **by design**: `_claim` skips the stale entry the timer released. |
| M08 | `sync.py` | `_SyncQueue._record` stops waking blocked producers of a bounded queue | **Caught**: `test_blocked_producer_wakes_when_one_slot_frees` (thread) |
| M09 | `threadqueue.py` | execution threads no longer mark themselves `inside` | **Caught**: `test_reentrant_submit_fails_instead_of_deadlocking` (thread) deadlocks and hits the 120 s per-test timeout (on Windows the timeout ends the run there; on POSIX it fails just that test) |
| M10 | `processqueue.py` | `ProcessQueue._execute` keeps ctl.slot published after the attempt | Not caught, **by design**: the stale mark still forces a respawn (see M11). |
| M11 | `processqueue.py` | M10 plus `_Slot.ensure` ignoring the stale mark | **Caught**: `test_cancel_during_retry_delay_does_not_poison_the_next_task` (process) |
| M12 | `checkpoint.py` | `Checkpoint._watch` records failures and cancellations too | **Caught**: `test_resume` (checkpoint), `test_resume_skips_recorded_inputs` (checkpoint), `test_cancelled_tasks_are_not_recorded` (checkpoint), `test_failures_are_not_recorded` (checkpoint), `test_second_run_skips_completed` (checkpoint) |
| M13 | `core.py` | `_RateGate` ignores burst | **Caught**: `test_burst_allows_initial_batch` (async) |
| M14 | `asyncqueue.py` | `AsyncQueue._record` signals idle before running done-callbacks | **Caught**: `test_join_waits_for_work_submitted_by_a_done_callback` (async) |
| M15 | `sync.py` | `_SyncQueue._abort_tasks` withdraws `must_complete` tasks even when kill=False | **Caught**: `test_timeout_runs_delayed_must_complete_with_auto_workers` (thread), `test_must_complete_survives_fail_first` (thread) |
| M16 | `asyncqueue.py` | `AsyncQueue._attempts` retry bound off by one | **Caught**: `test_retry_with_delay_and_backoff` (async) |
| M17 | `handle.py` | `TaskHandle._finish_unlocked` always hops through `call_soon_threadsafe` | Not caught, **expected**: a pure optimisation with identical semantics. |
| M18 | `options.py` | `resolve_opts` stops rejecting unknown option names | **Caught**: `test_submit_unknown_option_raises` (async), `test_unknown_key_raises` (options), `test_unknown_option_raises_on_foreign_thread` (shared) |
| M19 | `core.py` | heterogeneous `group()` submits entries before validating all of them | **Caught**: `test_invalid_group_entry_submits_nothing` (async) |
| M20 | `sync.py` | `_SyncQueue._claim` no longer cancels ordinary tasks while halting | **Caught**: `test_claim_while_halting_cancels_only_ordinary_tasks` (thread) |
| M21 | `options.py` | TaskOptions stops validating priority | **Caught**: `test_non_numeric_priority_is_rejected_and_the_queue_stays_usable` (async), `test_non_finite_priority_rejected` (options) ×3 cases, `test_non_numeric_priority_rejected` (options) ×4 cases, `test_overrides_are_validated_too` (options) |
| M22 | `core.py` | list inputs lose their checkpoint-key prefix | **Caught**: `test_list_and_tuple_inputs_do_not_share_a_key` (checkpoint), `test_list_keys_carry_a_prefix_and_tuple_keys_do_not` (checkpoint) |
| M23 | `core.py` | a partial's non-JSON bound values go into the key raw | **Caught**: `test_partial_binding_a_resource_is_checkpointable_and_resumes` (checkpoint) |
| M24 | `core.py` | a lambda is checkpointed under the shared `<lambda>` namespace | **Caught**: `test_lambda_needs_an_explicit_namespace` (checkpoint) |
| M25 | `asyncqueue.py` | bounded AsyncQueue batches are admitted partially again | **Caught**: `test_bounded_group_is_all_or_nothing` (async), `test_bounded_map_is_all_or_nothing` (async) |
| M26 | `core.py` | generated group ids restart after `reset()` | **Caught**: `test_generated_group_ids_stay_unique_across_reset` (async) |
| M27 | `core.py` | `_is_async_callable` ignores async `__call__` methods | **Caught**: `test_async_callable_object_is_awaited_without_a_thread` (async), `test_async_callable_object_is_rejected` (thread) |
| M28 | `sync.py` | the scheduled heap is never compacted | **Caught**: `test_cancelled_far_future_tasks_do_not_accumulate` (thread) |
| M29 | `checkpoint.py` | Checkpoint leaks its connection when setup fails | **Caught**: `test_failed_setup_closes_the_connection` (checkpoint) |
| M30 | `sharedqueue.py` | SharedQueue sends a closed-queue submission through the loop | **Caught**: `test_closed_queue_refuses_a_foreign_submit_without_the_loop` (shared) |

- [ ] **C-M.1** Run all thirty with Appendix C (about 25 minutes on the snapshot machine) and
  confirm every row.

---

## 8. Risk register: findings and their resolution

The first review pass found 24 issues; fixing them surfaced a 25th (R-25, a regression in the
unreleased rework). Every one now has a status:

- **Fixed:** the code changed, and the *Guard* column names the test that fails if the fix is
  reverted (each was verified by reverting it) and the drill in §7 that automates that check.
- **Documented:** the behaviour is inherent or a deliberate trade-off, and the docs now say so.
- **Accepted** / **Won't fix:** a conscious decision, with the reason given.

The *Evidence* column names the probe that shows today's behaviour.

#### Probe P11: the register's findings, after the fixes

```python
"""Probe P11: the risk-register findings, after the fixes."""

import asyncio
import threading
import time

from osiiso import AsyncQueue, QueueFullError, ThreadQueue


async def work(x):
    return x


async def main():
    # R-06: a bounded map() that does not fit is refused whole.
    q = AsyncQueue(size=2)
    try:
        q.map(work, [1, 2, 3])
    except QueueFullError as e:
        print("R-06.", "QueueFullError:", e)
    print("R-06.", "admitted by the refused batch:", q.pending_count)
    q.map(work, [1, 2])
    print("R-06.", "a batch that fits:", sorted((await q.run()).values))

    # R-09: generated group ids stay unique across reset().
    q = AsyncQueue()
    first = q.group(work, [1]).group_id
    await q.run()
    await q.shutdown()
    q.reset()
    print("R-09.", "group ids:", first, "then", q.group(work, [1]).group_id)

    # R-01: an incomparable priority is rejected before the task is admitted.
    q = AsyncQueue(workers=1)
    for i in range(5):
        q.submit(work, i, priority=1)
    try:
        q.submit(work, 99, priority="high")
    except TypeError as e:
        print("R-01.", "TypeError:", e)
    print("R-01.", "pending after the rejected submit:", q.pending_count)
    s = await asyncio.wait_for(q.run(), 5)
    print("R-01.", "run() completes:", s.succeeded, "succeeded")


asyncio.run(main())

# R-07: cancelled far-future tasks no longer pile up in the scheduled heap.
q = ThreadQueue(workers=1)
hs = [q.submit(time.sleep, 0, delay=3600) for _ in range(1000)]
for h in hs:
    h.cancel()
print("R-07.", "stats scheduled:", q.stats["scheduled"], "| heap entries left:", len(q._later))
q.shutdown()


# R-08 (by design): abandoned attempts keep their threads until the callable returns.
def exec_threads():
    return sum(1 for t in threading.enumerate() if t.name.startswith("osiiso-exec"))


with ThreadQueue(workers=1) as q:
    for _ in range(3):
        q.submit(time.sleep, 1.0, timeout=0.05)
    q.run()
print("R-08.", "osiiso-exec threads alive right after 3 timeouts:", exec_threads())
time.sleep(2.0)  # the abandoned sleeps take 1 s; leave margin for a loaded machine
print("R-08.", "after the sleeps return:", exec_threads())
```

Expected output:

```text
R-06. QueueFullError: queue is full: this batch needs more than the 2 free slot(s); nothing was submitted
R-06. admitted by the refused batch: 0
R-06. a batch that fits: [1, 2]
R-09. group ids: group-0 then group-1
R-01. TypeError: priority must be an int or float, not str
R-01. pending after the rejected submit: 5
R-01. run() completes: 5 succeeded
R-07. stats scheduled: 0 | heap entries left: 61
R-08. osiiso-exec threads alive right after 3 timeouts: 3
R-08. after the sleeps return: 0
```


| ID | Sev. | Finding | Status | Guard / evidence |
|---|---|---|---|---|
| **R-01** | Major | `TaskOptions` did not validate `priority`. A non-numeric value such as `priority="high"` raised from `submit()` *after* the task was counted and appended to the heap; the next heap operation killed the worker and `run()` never went idle. | **Fixed**: `__post_init__` requires a finite real number (not `bool`), so the error happens before anything is admitted. | `TestPriorityValidation`, `test_non_numeric_priority_is_rejected_and_the_queue_stays_usable`; M21; P11 |
| **R-02** | Major | Invariant I1 was unguarded: no test noticed if a task cancelled while queued ran its body. | **Fixed** (tests). | `test_cancelled_while_queued_never_runs_its_body` (both engines); M05, M06 |
| **R-03** | Major | Invariant I3 was unguarded in AsyncQueue (`join()` could return early), and slot-level backpressure was unguarded in the sync engine. | **Fixed** (tests). | `test_join_waits_for_work_submitted_by_a_done_callback` (both engines), `test_blocked_producer_wakes_when_one_slot_frees`; M14, M08 |
| **R-04** | Major | `SharedQueue` deadlocks if the owning loop blocks on a producer thread that is submitting (for example `thread.join()` inside a coroutine). | **Documented and mitigated.** The class docstring and reference page carry a warning, and a closed queue refuses on the calling thread without the round-trip. The open-queue case cannot be detected. | `test_closed_queue_refuses_a_foreign_submit_without_the_loop`; M30; P5 |
| **R-05** | Major | A tuple input and a list input shared a checkpoint key but made different calls, so a wrong value could be restored silently. `docs/internals.md` §12 claimed otherwise. | **Fixed**: list keys carry a `list:` prefix, and the internals text is corrected. | `test_list_and_tuple_inputs_do_not_share_a_key`, `test_list_keys_carry_a_prefix_and_tuple_keys_do_not`; M22; P8 line 9 |
| R-06 | Minor | A bounded `AsyncQueue.map()` that overflowed kept the tasks it had already admitted, and the caller got no handles for them. | **Fixed**: bounded batches are all-or-nothing (I10). | `test_bounded_map_is_all_or_nothing`, `test_bounded_group_is_all_or_nothing`, `test_bounded_async_batch_counts_only_inputs_that_will_run`; M25; P11 |
| R-07 | Minor | Cancelled far-future scheduled tasks kept their heap entries until due. | **Fixed**: `_drop_stale_later` rebuilds the heap once stale entries dominate. | `test_cancelled_far_future_tasks_do_not_accumulate`; M28; P11 |
| R-08 | Minor | An abandoned ThreadQueue attempt keeps its thread until the callable returns. | **Documented** (inherent: Python cannot stop a thread). | P11 |
| R-09 | Minor | Generated group ids restarted at `group-0` after `reset()`. | **Fixed**: a queue-lifetime counter. | `test_generated_group_ids_stay_unique_across_reset`; M26; P11 |
| R-10 | Minor | AsyncQueue runs sync callables on the loop's shared default executor, and timeouts abandon those threads. | **Documented** in the class docstring and reference page (a dedicated executor remains a design option). | C-AQ.14 |
| R-11 | Minor | All lambdas shared the default checkpoint namespace `<lambda>`. | **Fixed**: checkpointing a lambda requires `namespace=`. | `test_lambda_needs_an_explicit_namespace`; M24; P8 line 10 |
| R-12 | Info | Free-threaded CPython has not been evaluated. | **Documented** in `docs/installation.md`; the evaluation is still open. | C-X.14 |
| R-13 | Minor | `Checkpoint.__init__` leaked its connection if a `PRAGMA` failed. | **Fixed**. | `test_failed_setup_closes_the_connection`; M29 |
| R-14 | Nit | `RunSummary` mixes properties and methods. | **Won't fix**: changing it would break the public API. | C-RES.7 |
| R-15 | Info | A rate-gate reservation followed by a cancelled sleep still consumes its slot. | **Accepted**: the error is small and conservative (never faster than `rate`). | C-CORE.5 |
| R-16 | Minor | ThreadQueue accepted an object whose `__call__` is `async def`, and "succeeded" with an un-awaited coroutine. | **Fixed**: ThreadQueue rejects it, and AsyncQueue awaits it directly. | `test_async_callable_object_is_rejected`, `test_async_callable_object_is_awaited_without_a_thread`; M27 |
| R-17 | Minor | There was no per-test timeout, so deadlock regressions hung CI. | **Fixed**: `pytest-timeout`, 120 s per test. | M09's deadlock in `test_reentrant_submit_fails_instead_of_deadlocking` (thread) now hits the 120 s timeout instead of hanging the run (§7) |
| R-18 | Minor | Infinite-mode queues retain every `TaskResult` until `clear_results()`. | **Documented** in the queue docstrings and reference page. | P12 L3 |
| R-19 | Info | The ProcessQueue pool persists within a run, not across runs. | **Documented** in the module docstring, reference page, and README. | P12 L1 |
| R-20 | Minor | The per-run `run(fail_policy=...)` override was never executed by the tests. | **Fixed** (tests). | `test_run_fail_policy_override_applies_to_that_run_only` (both engines) |
| R-21 | Nit | `docs/internals.md` §5 said the two `CancelledError` classes are distinct "on some builds"; they are distinct on every CPython since 3.8. | **Fixed**. | C-HND.9 |
| R-22 | Minor | A ThreadQueue replacement thread whose initializer fails was untested. | **Fixed** (tests). | `test_replacement_thread_initializer_failure_aborts_the_queue` |
| R-23 | Info | Three tests asserted tight wall-clock upper bounds. | **Fixed**: each bound now leaves a margin of seconds (§5.4). | §5.4 |
| **R-24** | Major | `test_cancel_from_own_task_does_not_deadlock` failed about 8% of runs because of a race in the test. | **Fixed**: the test waits for a queue hand-off instead of the handle. 300 of 300 runs pass. | §5.4 |
| **R-25** | Major | *Found while fixing R-05.* The unreleased rework keyed a heterogeneous group's partials by their bound arguments, so a partial binding a session or client raised `TypeError` when checkpointed. That worked in 1.1.x. | **Fixed**: `_bound_value` keeps JSON configuration and keys everything else by its type name. | `test_partial_binding_a_resource_is_checkpointable_and_resumes`; M23; P8 line 11 |

- [ ] **C-R.1** For every *Fixed* finding, confirm that its guard fails when the fix is reverted. Drills
  M21–M30 automate this for the code fixes, and M05, M06, M08, M14, and M20 for the new tests.
- [ ] **C-R.2** For every *Documented* finding, find the sentence in the docs that now describes it.
- [ ] **C-R.3** Decide whether you agree with each *Accepted* and *Won't fix* status; a disagreement
  is a new finding (R-26 onward).

---

## Appendix A: sign-off sheet

Copy this table into the review record. A row is signed off only when every check in the section is
ticked with evidence, every question is answered and compared with Appendix B, every probe's output
matches, and every listed drill behaved as §7 says. List each finding by its R-number, or add new
ones as R-26, R-27, and so on.

The guide defines **168 checks** and **34 questions** in total.

| Section | Checks | Questions | Probes | Drills | Reviewer | Date | Findings |
|---|---|---|---|---|---|---|---|
| §3.1 `exceptions.py` | 4 | 1 | — | — |  |  |  |
| §3.2 `options.py` | 5 | 3 | — | M21 |  |  |  |
| §3.3 `result.py` | 7 | 2 | P1 | M18, M21 |  |  |  |
| §3.4 `handle.py` | 12 | 3 | — | M17 |  |  |  |
| §3.5 `group.py` | 6 | 1 | P2 | — |  |  |  |
| §3.6 `checkpoint.py` | 8 | 3 | P8 | M12, M22, M23, M24, M29 |  |  |  |
| §3.7 `core.py` | 23 | 4 | P3, P10 | M01, M13, M18, M19, M21, M22, M23, M24, M25, M26, M27 |  |  |  |
| §3.8 `asyncqueue.py` | 20 | 5 | P4 | M02, M03, M05, M14, M16, M25 |  |  |  |
| §3.9 `sharedqueue.py` | 7 | 1 | P5 | M30 |  |  |  |
| §3.10 `sync.py` | 18 | 4 | — | M04, M06, M07, M08, M15, M20, M28 |  |  |  |
| §3.11 `threadqueue.py` | 7 | 3 | P6 | M09, M27 |  |  |  |
| §3.12 `processqueue.py` | 10 | 3 | P7 | M10, M11 |  |  |  |
| §3.13 `shortcuts.py` | 4 | 1 | — | — |  |  |  |
| §3.14 `loop.py` | 3 | 0 | P9 | — |  |  |  |
| §3.15 `__init__.py` | 3 | 0 | — | — |  |  |  |
| §4 Cross-cutting reviews | 14 | 0 | P12 | — |  |  |  |
| §5 Test-suite review | 4 | 0 | — | — |  |  |  |
| §6 Tooling, packaging, CI, and docs | 9 | 0 | — | — |  |  |  |
| §7 Mutation drill catalogue (all 30 verified) | 1 | 0 | — | all |  |  |  |
| §8 Risk register | 3 | 0 | P11 | — |  |  |  |

## Appendix B: answer key

Answer each question yourself before reading these. Where your answer differs, go back to the code,
because the code, not this key, is authoritative.

**Q-EXC.1** `"0 task(s) failed"`. No library path builds an empty one: `raise_for_errors` raises only
when its list of bad results is non-empty. Only user code could.

**Q-OPT.1** `TaskOptions` is frozen (and slotted), and nothing in the package mutates one. What varies
per task lives on the `_Task` and its handle, not on the options. Even `group()` *replaces* the
options (`opts.replace(group_id=gid)`) instead of mutating them.

**Q-OPT.2** `resolve_opts(my_opts, {"name": "x"})` returns `dataclasses.replace(my_opts, name="x")`,
a new, validated object. `my_opts` is untouched, and could not be changed anyway because it is frozen.

**Q-OPT.3** `priority`. It must be a finite real number and not a `bool`, because an incomparable
value breaks the heap and used to hang the queue (R-01). That validation now exists (drill M21).
`retries` is still unvalidated for type, so requiring an integer there is also a reasonable answer.

**Q-RES.1** No. `_record` appends results as tasks *finish*, and `run()` slices `self._results[idx:]`,
so the order is completion order. The deciding line is `self._results.append(result)` in each
engine's `_record`.

**Q-RES.2** `status == "succeeded"` with `attempts == 0` and a `message` of
`"restored from checkpoint"` (or `"… (value not retained)"`). `started_at` is `None` and `duration`
is `0.0`.

**Q-HND.1** It keeps the critical section minimal and avoids calling into the event loop while
holding a lock that resolver threads contend for. Correctness comes from the re-check of `_result`
*under* the lock, not from where the future is created.

**Q-HND.2** The finishing thread's `_store_result` snapshots both waiters under the lock. In
`_finish_unlocked`, `asyncio.get_running_loop()` raises on that thread (it has no running loop), so
`here` is `None`. Neither waiter belongs to `here`, so each gets
`loop.call_soon_threadsafe(_resolve, w, result)` on its own loop, where `_resolve` sets the result
unless the awaiting coroutine already cancelled its future. If the finishing thread did run the loop
that owns one of the waiters, that waiter would be resolved directly instead.

**Q-HND.3** Both sides take `self._lock`. `_store_result` sets `_result` and detaches `_callbacks`
inside the lock. `add_done_callback` appends only if `_result is None` inside the lock; otherwise it
invokes the callback immediately. A callback is therefore either in the detached list (and invoked
once by the finisher) or sees the result (and runs once, immediately).

**Q-GRP.1** `values()` returns a tuple aligned 1:1 with submission order, or raises. `summary.values`
holds only succeeded values, in result order. The cost is all-or-nothing: a single failure or
cancellation means no values at all; use `wait()` when you need partial results.

**Q-CKP.1** Callables do not reliably survive pickling (lambdas, closures, and local functions fail),
and `repr()` embeds memory addresses, so its keys would never match across processes. Canonical JSON
of the *input* is stable across runs and processes.

**Q-CKP.2** Between the task returning and `_watch`'s `record()` committing. The record happens in a
done-callback after the result is stored, so a crash in that window re-runs the input on the next
pass. An unencodable value is never recorded at all, and also re-runs.

**Q-CKP.3** Restored tasks never pass through `_record`, so they are missing from
`RunSummary.results` and `.values`. Reading `summary.values` on a resumed run loses every restored
item and misaligns with the inputs. Use `group.values()` or the handles, which carry the restored
values.

**Q-CORE.1** Sentinels sort after all real work. When `_stop_workers` enqueues them, workers first
drain any real task still in the ready queue (for example, one a done-callback just submitted)
before exiting. That ordering is also why finite `run()` survives drill M14.

**Q-CORE.2** For `group(fn, items)` it is `_callable_name(fn)`, looking through partials. The
heterogeneous form has no default: pass `namespace=` or an explicit `group_id=`, or a `ValueError`
is raised. A lambda has no usable name either, so checkpointing one needs `namespace=` as well.

**Q-CORE.3** One loop round-trip for a whole `map()` / `group()` instead of one per task. Inside that
round-trip every nested `_enqueue` already runs on the loop thread, so it does not marshal again.
The batch is also admitted contiguously, with no interleaving from other producers.

**Q-CORE.4** `add_done_callback` on a handle that is already finished invokes the callback
immediately. If the handle is not finished yet, the callback is registered and the finisher invokes
it. Either way `record` runs exactly once (C-HND.3).

**Q-AQ.1** B's runner had been created but had not taken its first step. A's failure reaches
`_record`, then `_abort(kill=False)`, then `runner_B.cancel()`, so B's coroutine receives
`CancelledError` before its body starts and `_attempts` never records anything. In B's worker,
`await runner` raises, `runner.cancelled()` is true so the error is swallowed, and the `finally`
sees `not h.done()` and calls `self._record(h, make_result(h, "cancelled", message="cancelled"))`.
The status is `cancelled`.

**Q-AQ.2** A scheduled task can leave `_waiting` early only through `_withdraw`, which always cancels
its `TimerHandle`, and a cancelled handle's callback never runs. Any `_release` that does run is
therefore for a task that is still waiting. The worker's claim step would catch a mistake anyway.

**Q-AQ.3** On the timeout, `_timed_out` is set and `_abort(kill=False)` sets `_halt`, withdraws
nothing (the only task is `must_complete`), and leaves its timer armed; `run()` then waits for idle.
At 0.2 s the timer fires `_release`, which puts the task on the ready queue and calls
`_spawn_workers`. Spawning is allowed while halted (I7), so one worker is created, claims the task,
runs it (halted, but `must_complete`), and records success. The queue goes idle, `run()` stops the
workers, and the summary reports `timed_out=True` with the task succeeded. Before the fix, spawning
was refused while halted and `run()` hung.

**Q-AQ.4** `join()` and every other idle waiter would wake before callback-submitted work is
counted: `asyncio.Event.set()` resolves waiters immediately, and a later `clear()` does not undo that.
Finite `run()` survives only because stop sentinels sort after real work, while `join()` would
return early (drill M14, now caught by `test_join_waits_for_work_submitted_by_a_done_callback`).

**Q-AQ.5** `wait_for` times out, and the handle records a `TimeoutError` failure (or retries). The
thread in the loop's **default executor** cannot be killed, so it keeps running the function for the
full 10 s, occupying an executor slot, and its result is discarded. Repeated, this can exhaust the
default executor and delay unrelated `to_thread` / `run_in_executor` calls in the application
(R-10).

**Q-SQ.1** The whole batch is admitted inside a single loop callback: contiguous, with consecutive
sequence numbers, no interleaving with other producers, and one error surfaced at the call site. On a
bounded queue it is also all-or-nothing: a batch that does not fit raises `QueueFullError` before
anything is admitted (I10; R-06).

**Q-SY.1** Helpers re-acquire it on the same thread. `_timer_loop` holds it through `_timer_cond`
and calls `_spawn_workers`, which runs `with self._lock` again; `_enqueue` holds it while calling
`_ensure_timer`. `Condition.wait` releases an `RLock` completely, recursion included, so waits
remain safe.

**Q-SY.2** A worker pops the task from `_waiting` but has not yet registered it in `_active`.
`handle.cancel()` runs in that gap: `_active` misses and `_waiting` misses, so it returns `False`,
and the task then runs even though it had not started when the caller tried to cancel it. With both
steps in one critical section, `cancel()` either withdraws the task or finds it active and
interrupts it.

**Q-SY.3** With `size` set, `_record` notifies `_done_cond` on every completion, so the producer
wakes as soon as `_outstanding < size`. Drill M08 notified only when the queue went idle, so the
producer waited for a full drain. The whole suite used to pass anyway;
`test_blocked_producer_wakes_when_one_slot_frees` now catches it.

**Q-SY.4** `_record` decrements `_outstanding` *before* running callbacks, so a callback can submit
to a bounded queue without deadlocking. Without `_publishing`, an idle waiter could wake in that gap
(outstanding at 0), and `run()` could stop workers and summarise before the callback's follow-up
work had been admitted.

**Q-TQ.1** A late interrupt aimed at a finished attempt (whose `ctl.wake` still points at the old
event) must not wake the next attempt, and an abandoned attempt's eventual outcome must not land in
the next attempt's box. Fresh objects per attempt make that cross-talk impossible.

**Q-TQ.2** The initializer runs in `_exec_main` on the very thread that runs the tasks, before its
first job. A replacement thread started after an abandonment runs the initializer again before its
first job. `_Executor._spawn` waits for that readiness in both cases.

**Q-TQ.3** The supervisor's deadline passes, so `ex.abandon()` sends `None` to the old thread's job
queue and forgets the thread; `TimeoutError` is raised, and the attempt is retried or recorded as
failed. The old thread keeps running the callable. When it returns, the outcome goes into a box
nobody reads, and the thread exits on the `None`. The next attempt's `ex.submit` finds no thread,
so `_spawn()` starts a new one, which runs the initializer, then the job.

**Q-PQ.1** Otherwise the parent itself holds an open write end of the child's pipe. When the child
dies, the parent never sees EOF on `conn`, so a crash is not reported through the pipe.

**Q-PQ.2** First, `_execute` clears `ctl.slot` in `finally`, so an interrupt that arrives after the
attempt cannot reach the slot. Second, `terminate()` marks the slot stale, and `ensure()` respawns a
stale slot even if it still looks alive. M10 removes only the first guard; the second still forces a
respawn, so the next task never lands on the dying process. M11 removes both, and the regression
test fails with `worker process died (exit code -15)`.

**Q-PQ.3** An unpicklable *return value* is handled in the child: `_send_safe` sends
`RuntimeError("task result could not be pickled: …")`, and that becomes the task's (retriable)
failure. An unpicklable *callable or argument* fails in the parent: `conn.send` raises (for example
`PicklingError`), that exception becomes the task's failure, and the subprocess stays healthy.

**Q-SC.1** The shortcuts return `grp.values()`, which is built from the group's handles, and
restored handles are already succeeded with the stored value. `RunSummary` covers only results that
went through `_record` during this run.

---

## Appendix C: the drill runner

Save this as `run_drills.py` **outside** the repository and run it with the project's interpreter:

```bash
python ../osiiso-review/run_drills.py .            # all thirty (about 25 minutes)
python ../osiiso-review/run_drills.py . M02 M14     # selected drills
```

Every drill copies `src/`, `tests/`, and `pyproject.toml` into a fresh temporary directory, replaces
one exact fragment, and runs the whole suite there. If a fragment is no longer found exactly once,
the runner stops and tells you the code has moved on; update that drill before trusting §7. Results
are merged into `drills.json` next to the script, so re-running a few drills keeps the others. The
example smoke tests are skipped, because the scratch copy has no `examples/` directory. A
test that deadlocks is reported as caught by the per-test timeout. On Windows that timeout ends the
run, so the output shows no `FAILED` line for it, and the runner detects it from the unfinished test.

```python
"""Run osiiso's mutation drills in a scratch copy of the repository.

Usage (with the project's interpreter, from anywhere outside the repo):

    python run_drills.py <path-to-repo> [M01 M02 ...]

Each drill copies src/, tests/, and pyproject.toml into a fresh temporary
directory, replaces exactly one code fragment, and runs the full test suite
there with PYTHONPATH pointing at the mutated copy. The working tree is never
modified. Results are printed and written to drills.json next to this script.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

TIMEOUT = 400  # seconds per drill; pytest-timeout fails a hung test after 120 s

DRILLS = [
    ("M01", "core.py", "_callable_name stops looking through functools.partial",
     "    while isinstance(fn, partial):\n        fn = fn.func\n    return getattr",
     "    return getattr"),
    ("M02", "asyncqueue.py", "AsyncQueue._worker loses its supervisor record in `finally`",
     "                    if not h.done():\n                        # Cancelled before its first step, so _attempts never got to record it.\n"
     "                        self._record(h, make_result(h, \"cancelled\", message=\"cancelled\"))\n",
     ""),
    ("M03", "asyncqueue.py", "AsyncQueue._spawn_workers refuses to spawn while halted",
     "        if self._closed or not self._started or self._loop is None:\n            return\n        target",
     "        if self._closed or self._halt or not self._started or self._loop is None:\n            return\n        target"),
    ("M04", "sync.py", "_SyncQueue._spawn_workers refuses to spawn while halted",
     "            if self._closed or not self._started:\n                return\n            target = self._target_workers()",
     "            if self._closed or self._halt or not self._started:\n                return\n            target = self._target_workers()"),
    ("M05", "asyncqueue.py", "AsyncQueue._worker runs stale (withdrawn) ready entries",
     "                if self._waiting.pop(h.task_id, None) is None:\n                    continue\n",
     "                self._waiting.pop(h.task_id, None)\n"),
    ("M06", "sync.py", "_SyncQueue._claim runs stale (withdrawn) ready entries",
     "            if self._waiting.pop(h.task_id, None) is None:\n                return None\n",
     "            self._waiting.pop(h.task_id, None)\n"),
    ("M07", "sync.py", "_SyncQueue._timer_loop releases withdrawn scheduled tasks too",
     "                if tid in self._timed:\n                    self._timed.discard(tid)\n                    self._ready.put(t)\n                    self._spawn_workers()",
     "                self._timed.discard(tid)\n                self._ready.put(t)\n                self._spawn_workers()"),
    ("M08", "sync.py", "_SyncQueue._record stops waking blocked producers of a bounded queue",
     "                if self._size or (self._outstanding == 0 and self._publishing == 0):",
     "                if self._outstanding == 0 and self._publishing == 0:"),
    ("M09", "threadqueue.py", "execution threads no longer mark themselves `inside`",
     "    local.inside = True\n    if initializer is not None:",
     "    if initializer is not None:"),
    ("M10", "processqueue.py", "ProcessQueue._execute keeps ctl.slot published after the attempt",
     "        try:\n            return self._exchange(t, ctl, slot)\n        finally:\n            ctl.slot = None",
     "        return self._exchange(t, ctl, slot)"),
    ("M11", "processqueue.py", "M10 plus _Slot.ensure ignoring the stale mark",
     "            if self.proc is not None and not self.stale and self.proc.is_alive():",
     "            if self.proc is not None and self.proc.is_alive():"),
    ("M12", "checkpoint.py", "Checkpoint._watch records failures and cancellations too",
     "            if h.status != \"succeeded\":\n                return\n            self.record(",
     "            self.record("),
    ("M13", "core.py", "_RateGate ignores burst",
     "            return max(0.0, tat - self._tau - now)",
     "            return max(0.0, tat - now)"),
    ("M14", "asyncqueue.py", "AsyncQueue._record signals idle before running done-callbacks",
     "        h._invoke_callbacks(callbacks)\n        if self._outstanding <= 0:\n            self._idle.set()",
     "        if self._outstanding <= 0:\n            self._idle.set()\n        h._invoke_callbacks(callbacks)"),
    ("M15", "sync.py", "_SyncQueue._abort_tasks withdraws must_complete tasks even when kill=False",
     "            dropped = [t for t in self._waiting.values() if kill or not t.opts.must_complete]",
     "            dropped = list(self._waiting.values())"),
    ("M16", "asyncqueue.py", "AsyncQueue._attempts retry bound off by one",
     "h.attempts <= o.retries and not (self._halt and not o.must_complete)",
     "h.attempts < o.retries and not (self._halt and not o.must_complete)"),
    ("M17", "handle.py", "TaskHandle._finish_unlocked always hops through call_soon_threadsafe",
     "            if loop is here:\n                _resolve(w, result)",
     "            if False:\n                _resolve(w, result)"),
    ("M18", "options.py", "resolve_opts stops rejecting unknown option names",
     "    if unknown:\n        raise TypeError",
     "    if False:\n        raise TypeError"),
    ("M19", "core.py", "heterogeneous group() submits entries before validating all of them",
     "        entries = list(tasks)\n        plan = [_group_entry(e) for e in entries]\n        if checkpoint is None:\n"
     "            _require_room(len(plan), self._room())\n"
     "            return self._group_cls(gid, [self._enqueue(fn, args, opts) for fn, args in plan])",
     "        entries = list(tasks)\n        if checkpoint is None:\n            _require_room(len(entries), self._room())\n"
     "            return self._group_cls(gid, [self._enqueue(*_group_entry(e), opts) for e in entries])\n"
     "        plan = [_group_entry(e) for e in entries]"),
    ("M20", "sync.py", "_SyncQueue._claim no longer cancels ordinary tasks while halting",
     "            if not self._halt or t.opts.must_complete:",
     "            if True:"),
    # Guards added by the review fixes (§8).
    ("M21", "options.py", "TaskOptions stops validating priority",
     "        if isinstance(self.priority, bool) or not isinstance(self.priority, numbers.Real):\n"
     "            raise TypeError(f\"priority must be an int or float, not {type(self.priority).__name__}\")\n"
     "        if not math.isfinite(self.priority):\n            raise ValueError(\"priority must be finite\")\n",
     ""),
    ("M22", "core.py", "list inputs lose their checkpoint-key prefix",
     "    return \"list:\" + key if isinstance(entry, list) else key", "    return key"),
    ("M23", "core.py", "a partial's non-JSON bound values go into the key raw",
     "    keywords = {k: _bound_value(v) for k, v in fn.keywords.items()}\n"
     "    return [_callable_name(fn), [_bound_value(v) for v in fn.args], keywords, list(args)]",
     "    return [_callable_name(fn), list(fn.args), dict(fn.keywords), list(args)]"),
    ("M24", "core.py", "a lambda is checkpointed under the shared <lambda> namespace",
     "        ns = namespace or _default_namespace(fn)\n", "        ns = namespace or _callable_name(fn)\n"),
    ("M25", "asyncqueue.py", "bounded AsyncQueue batches are admitted partially again",
     "        return self._size - self._outstanding if self._size else None", "        return None"),
    ("M26", "core.py", "generated group ids restart after reset()",
     "f\"group-{next(self._group_ids)}\"", "f\"group-{next(self._counter)}\""),
    ("M27", "core.py", "_is_async_callable ignores async __call__ methods",
     "    try:\n        call = type(fn).__call__\n    except AttributeError:\n        return False\n    return iscoroutinefunction(call)",
     "    return False"),
    ("M28", "sync.py", "the scheduled heap is never compacted",
     "        if len(self._later) > 64 and len(self._later) > 2 * len(self._timed):", "        if False:"),
    ("M29", "checkpoint.py", "Checkpoint leaks its connection when setup fails",
     "        except BaseException:\n            self._db.close()\n            raise", "        except BaseException:\n            raise"),
    ("M30", "sharedqueue.py", "SharedQueue sends a closed-queue submission through the loop",
     "        self._check_accepting()\n        return self._marshal(", "        return self._marshal("),
]


def copy_repo(repo: Path, work: Path) -> None:
    shutil.copytree(repo / "src", work / "src")
    shutil.copytree(repo / "tests", work / "tests")
    shutil.copy2(repo / "pyproject.toml", work / "pyproject.toml")


def apply(work: Path, fname: str, old: str, new: str) -> None:
    target = work / "src" / "osiiso" / fname
    src = target.read_text(encoding="utf-8")
    if src.count(old) != 1:
        raise SystemExit(f"anchor for {fname} found {src.count(old)} times: the code has moved on; update the drill")
    target.write_text(src.replace(old, new), encoding="utf-8")


def run_suite(work: Path) -> tuple[str, str]:
    env = dict(os.environ, PYTHONPATH=str(work / "src"), PYTHONDONTWRITEBYTECODE="1")
    # The copy has no examples/, and drills measure the unit suite, so the example smoke tests are skipped.
    cmd = [sys.executable, "-m", "pytest", "-v", "-p", "no:cacheprovider", "--no-header", "--ignore=tests/test_examples.py"]
    try:
        proc = subprocess.run(cmd, cwd=work, env=env, capture_output=True, text=True, timeout=TIMEOUT)
        return "finished", proc.stdout
    except subprocess.TimeoutExpired as exc:
        out = exc.stdout.decode() if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        return "timeout", out


def main() -> None:
    repo = Path(sys.argv[1]).resolve()
    wanted = set(sys.argv[2:])
    store = Path(__file__).with_name("drills.json")
    results = json.loads(store.read_text(encoding="utf-8")) if store.exists() else {}  # re-running a subset keeps the rest
    for mid, fname, desc, old, new in DRILLS:
        if wanted and mid not in wanted:
            continue
        with tempfile.TemporaryDirectory(prefix=f"osiiso-{mid}-") as tmp:
            work = Path(tmp)
            copy_repo(repo, work)
            if mid == "M11":  # stacks on M10
                m10 = next(d for d in DRILLS if d[0] == "M10")
                apply(work, m10[1], m10[3], m10[4])
            apply(work, fname, old, new)
            start = time.perf_counter()
            status, out = run_suite(work)
        failed = sorted(set(re.findall(r"^(tests/\S+::\S+) FAILED", out, re.M)))
        test_lines = [ln for ln in out.splitlines() if ln.startswith("tests/")]
        last = test_lines[-1] if test_lines else ""
        unfinished = last.split()[0] if last and not re.search(r"PASSED|FAILED|ERROR|SKIPPED|XFAIL|XPASS", last) else None
        # pytest-timeout's thread method (the default on Windows) ends the whole run at the first
        # timeout without a FAILED line; the signal method (POSIX) fails just that test instead.
        timed_out = unfinished if unfinished and "Timeout" in out else None
        hung = unfinished if status == "timeout" and not timed_out else None
        results[mid] = {"desc": desc, "status": status, "seconds": round(time.perf_counter() - start, 1), "failed": failed,
                        "hung": hung, "timed_out": timed_out}
        if timed_out:
            verdict = f"caught: {timed_out} hit the 120 s per-test timeout"
        elif hung:
            verdict = "HANG " + hung
        else:
            verdict = f"caught by {len(failed)} test(s)" if failed else "NOT caught"
        print(f"{mid}  {verdict}  — {desc}", flush=True)
        for name in failed:
            print(f"       {name}", flush=True)
        Path(__file__).with_name("drills.json").write_text(json.dumps(results, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
```

---


---

## Appendix D: complete symbol index

Generated from the source's AST at the snapshot. Every class, function, method, and module-level
constant in the package appears here, with the section that reviews it. Tick each one off as you go.

### `exceptions.py` (§3.1)

| Symbol | Kind | Lines |
|---|---|---|
| `OsiisoError` | class | 11–12 |
| `ClosedError` | class | 15–16 |
| `QueueFullError` | class | 19–26 |
| `ExecutionError` | class | 29–50 |
| `ExecutionError.__init__` | method | 36–50 |

### `options.py` (§3.2)

| Symbol | Kind | Lines |
|---|---|---|
| `TaskOptions` | class | 13–91 |
| `TaskOptions.__post_init__` | method | 57–80 |
| `TaskOptions.replace` | method | 82–91 |
| `OPTION_FIELDS` | constant | 94 |
| `_DEFAULT` | constant | 96 |
| `resolve_opts` | function | 99–119 |

### `result.py` (§3.3)

| Symbol | Kind | Lines |
|---|---|---|
| `TaskStatus` | constant | 12 |
| `TaskResult` | class | 16–53 |
| `RunSummary` | class | 57–190 |
| `RunSummary.errors` | property | 78–80 |
| `RunSummary.values` | property | 83–85 |
| `RunSummary.ok` | property | 88–90 |
| `RunSummary.by_task_id` | method | 92–94 |
| `RunSummary.by_name` | method | 96–101 |
| `RunSummary.by_group` | method | 103–108 |
| `RunSummary.successes` | method | 110–112 |
| `RunSummary.cancellations` | method | 114–116 |
| `RunSummary.raise_for_errors` | method | 118–129 |
| `RunSummary.display` | method | 131–155 |
| `RunSummary.from_results` | method | 158–190 |
| `make_result` | function | 193–228 |

### `handle.py` (§3.4)

| Symbol | Kind | Lines |
|---|---|---|
| `logger` | constant | 20 |
| `TaskState` | constant | 22 |
| `_BaseHandle` | class | 25–225 |
| `_BaseHandle.__init__` | method | 62–96 |
| `_BaseHandle.__repr__` | method | 98–100 |
| `_BaseHandle.status` | property | 103–105 |
| `_BaseHandle.attempts` | property | 108–110 |
| `_BaseHandle.done` | method | 112–114 |
| `_BaseHandle.cancelled` | method | 116–119 |
| `_BaseHandle.result` | method | 121–130 |
| `_BaseHandle.exception` | method | 132–134 |
| `_BaseHandle.value` | method | 136–149 |
| `_BaseHandle.cancel` | method | 151–155 |
| `_BaseHandle.add_done_callback` | method | 157–169 |
| `_BaseHandle._invoke_callback` | method | 171–176 |
| `_BaseHandle._mark_running` | method | 178–183 |
| `_BaseHandle._mark_retrying` | method | 185–187 |
| `_BaseHandle._mark_finished` | method | 189–202 |
| `_BaseHandle._store_result` | method | 204–214 |
| `_BaseHandle._invoke_callbacks` | method | 216–219 |
| `_BaseHandle._finish_locked` | method | 221–222 |
| `_BaseHandle._finish_unlocked` | method | 224–225 |
| `TaskHandle` | class | 228–291 |
| `TaskHandle.__init__` | method | 239–243 |
| `TaskHandle.__await__` | method | 245–247 |
| `TaskHandle.wait` | async method | 249–265 |
| `TaskHandle._finish_locked` | method | 267–270 |
| `TaskHandle._finish_unlocked` | method | 272–291 |
| `_resolve` | function | 294–297 |
| `SyncTaskHandle` | class | 300–329 |
| `SyncTaskHandle.__init__` | method | 308–311 |
| `SyncTaskHandle.wait` | method | 313–325 |
| `SyncTaskHandle._finish_locked` | method | 327–329 |

### `group.py` (§3.5)

| Symbol | Kind | Lines |
|---|---|---|
| `as_completed` | async function | 15–34 |
| `iter_completed` | function | 37–60 |
| `_GroupBase` | class | 63–92 |
| `_GroupBase.__init__` | method | 73–76 |
| `_GroupBase.__iter__` | method | 78–80 |
| `_GroupBase.__len__` | method | 82–84 |
| `_GroupBase.__repr__` | method | 86–88 |
| `_GroupBase.cancel` | method | 90–92 |
| `TaskGroup` | class | 95–116 |
| `TaskGroup.wait` | async method | 98–102 |
| `TaskGroup.values` | async method | 104–112 |
| `TaskGroup.as_completed` | method | 114–116 |
| `SyncTaskGroup` | class | 119–162 |
| `SyncTaskGroup.wait` | method | 122–140 |
| `SyncTaskGroup.values` | method | 142–154 |
| `SyncTaskGroup.as_completed` | method | 156–162 |

### `checkpoint.py` (§3.6)

| Symbol | Kind | Lines |
|---|---|---|
| `logger` | constant | 36 |
| `_SCHEMA` | constant | 38 |
| `_CHUNK` | constant | 51 |
| `Hit` | class | 54–64 |
| `canonical_key` | function | 67–91 |
| `_default_encode` | function | 94–96 |
| `Checkpoint` | class | 99–321 |
| `Checkpoint.__init__` | method | 139–156 |
| `Checkpoint.__repr__` | method | 158–162 |
| `Checkpoint.__enter__` | method | 164–166 |
| `Checkpoint.__exit__` | method | 168–176 |
| `Checkpoint.is_done` | method | 178–183 |
| `Checkpoint.lookup` | method | 185–217 |
| `Checkpoint.record` | method | 219–259 |
| `Checkpoint.count` | method | 261–269 |
| `Checkpoint.namespaces` | method | 271–276 |
| `Checkpoint.clear` | method | 278–293 |
| `Checkpoint.close` | method | 295–301 |
| `Checkpoint._ensure_open` | method | 303–310 |
| `Checkpoint._watch` | method | 312–321 |

### `core.py` (§3.7)

| Symbol | Kind | Lines |
|---|---|---|
| `logger` | constant | 29 |
| `FailPolicy` | constant | 31 |
| `QueueMode` | constant | 32 |
| `TimeoutPolicy` | constant | 33 |
| `_callable_name` | function | 36–51 |
| `_is_async_callable` | function | 54–62 |
| `_auto_limit` | function | 65–67 |
| `_schedule_target` | function | 70–83 |
| `_emit` | function | 86–98 |
| `_Task` | class | 102–114 |
| `_stop_task` | function | 117–126 |
| `_RateGate` | class | 129–161 |
| `_RateGate.__init__` | method | 139–149 |
| `_RateGate.reserve` | method | 151–161 |
| `_check_run_args` | function | 164–173 |
| `_fan` | function | 176–190 |
| `_group_entry` | function | 193–201 |
| `_bound_value` | function | 204–218 |
| `_call_keyable` | function | 221–231 |
| `_default_namespace` | function | 234–244 |
| `_require_room` | function | 247–254 |
| `_never_cancels` | function | 257–259 |
| `_task_key` | function | 262–281 |
| `_SubmitPlane` | class | 284–599 |
| `_SubmitPlane._enqueue` | method | 297–303 |
| `_SubmitPlane._cancel_task` | method | 305–311 |
| `_SubmitPlane._batch` | method | 313–315 |
| `_SubmitPlane._room` | method | 317–323 |
| `_SubmitPlane._make_handle` | method | 325–348 |
| `_SubmitPlane._new_task` | method | 350–362 |
| `_SubmitPlane._restored_handle` | method | 364–382 |
| `_SubmitPlane._enqueue_tracked` | method | 384–411 |
| `_SubmitPlane._map` | method | 413–433 |
| `_SubmitPlane._group` | method | 435–463 |
| `_SubmitPlane.submit` | method | 465–485 |
| `_SubmitPlane.map` | method | 487–528 |
| `_SubmitPlane.group` | method | 530–573 |
| `_SubmitPlane.task` | method | 575–599 |
| `_QueueBase` | class | 602–715 |
| `_QueueBase.__init__` | method | 611–666 |
| `_QueueBase.closed` | property | 669–671 |
| `_QueueBase.results` | property | 674–676 |
| `_QueueBase.clear_results` | method | 678–680 |
| `_QueueBase._reset_state` | method | 682–691 |
| `_QueueBase._backlog` | method | 693–699 |
| `_QueueBase._target_workers` | method | 701–706 |
| `_QueueBase._check_accepting` | method | 708–715 |
| `BoundTask` | class | 718–782 |
| `BoundTask.__init__` | method | 727–731 |
| `BoundTask.__call__` | method | 733–743 |
| `BoundTask.map` | method | 745–758 |
| `BoundTask.group` | method | 760–773 |
| `BoundTask.__name__` | property | 776–778 |
| `BoundTask.__repr__` | method | 780–782 |

### `asyncqueue.py` (§3.8)

| Symbol | Kind | Lines |
|---|---|---|
| `AsyncQueue` | class | 37–573 |
| `AsyncQueue.__init__` | method | 88–125 |
| `AsyncQueue._new_primitives` | method | 127–132 |
| `AsyncQueue.active_count` | property | 135–137 |
| `AsyncQueue.pending_count` | property | 140–142 |
| `AsyncQueue.stats` | property | 145–154 |
| `AsyncQueue.start` | async method | 156–177 |
| `AsyncQueue.join` | async method | 179–183 |
| `AsyncQueue.run` | async method | 185–233 |
| `AsyncQueue.shutdown` | async method | 235–257 |
| `AsyncQueue.__aenter__` | async method | 259–261 |
| `AsyncQueue.__aexit__` | async method | 263–265 |
| `AsyncQueue.cancel` | method | 267–281 |
| `AsyncQueue.reset` | method | 283–300 |
| `AsyncQueue._bind_loop` | method | 302–313 |
| `AsyncQueue._enqueue` | method | 315–344 |
| `AsyncQueue._arm` | method | 346–353 |
| `AsyncQueue._release` | method | 355–359 |
| `AsyncQueue._room` | method | 361–363 |
| `AsyncQueue._backlog` | method | 365–367 |
| `AsyncQueue._spawn_workers` | method | 369–380 |
| `AsyncQueue._worker` | async method | 382–417 |
| `AsyncQueue._attempts` | async method | 419–453 |
| `AsyncQueue._call` | async method | 456–470 |
| `AsyncQueue._record` | method | 472–487 |
| `AsyncQueue._cancel_task` | method | 489–499 |
| `AsyncQueue._cancel_local` | method | 501–515 |
| `AsyncQueue._withdraw` | method | 517–525 |
| `AsyncQueue._abort` | method | 527–538 |
| `AsyncQueue._cancel_pending` | method | 540–552 |
| `AsyncQueue._stop_workers` | async method | 554–563 |
| `AsyncQueue._purge_ready` | method | 565–573 |

### `sharedqueue.py` (§3.9)

| Symbol | Kind | Lines |
|---|---|---|
| `SharedQueue` | class | 24–108 |
| `SharedQueue._enqueue` | method | 66–72 |
| `SharedQueue._batch` | method | 74–76 |
| `SharedQueue._marshal` | method | 78–108 |

### `sync.py` (§3.10)

| Symbol | Kind | Lines |
|---|---|---|
| `_Cancelled` | class | 26–27 |
| `_Ctl` | class | 30–52 |
| `_Ctl.__init__` | method | 35–39 |
| `_Ctl.interrupt` | method | 41–52 |
| `_SyncQueue` | class | 55–654 |
| `_SyncQueue.__init__` | method | 63–108 |
| `_SyncQueue.active_count` | property | 111–114 |
| `_SyncQueue.pending_count` | property | 117–120 |
| `_SyncQueue.stats` | property | 123–133 |
| `_SyncQueue.start` | method | 135–153 |
| `_SyncQueue.join` | method | 155–159 |
| `_SyncQueue.run` | method | 161–212 |
| `_SyncQueue.shutdown` | method | 214–245 |
| `_SyncQueue.__enter__` | method | 247–249 |
| `_SyncQueue.__exit__` | method | 251–253 |
| `_SyncQueue.cancel` | method | 255–266 |
| `_SyncQueue.reset` | method | 268–291 |
| `_SyncQueue._inside` | method | 293–295 |
| `_SyncQueue._validate_fn` | method | 297–302 |
| `_SyncQueue._worker_ctx` | method | 304–316 |
| `_SyncQueue._close_worker_ctx` | method | 318–319 |
| `_SyncQueue._execute` | method | 321–337 |
| `_SyncQueue._enqueue` | method | 339–374 |
| `_SyncQueue._ensure_timer` | method | 376–381 |
| `_SyncQueue._timer_loop` | method | 383–404 |
| `_SyncQueue._drop_stale_later` | method | 406–414 |
| `_SyncQueue._backlog` | method | 416–418 |
| `_SyncQueue._spawn_workers` | method | 420–437 |
| `_SyncQueue._worker` | method | 439–467 |
| `_SyncQueue._claim` | method | 469–485 |
| `_SyncQueue._attempts` | method | 487–537 |
| `_SyncQueue._record` | method | 539–564 |
| `_SyncQueue._await_idle` | method | 566–576 |
| `_SyncQueue._cancel_task` | method | 578–596 |
| `_SyncQueue._abort` | method | 598–606 |
| `_SyncQueue._abort_tasks` | method | 608–625 |
| `_SyncQueue._stop_workers` | method | 627–641 |
| `_SyncQueue._purge_ready` | method | 643–654 |

### `threadqueue.py` (§3.11)

| Symbol | Kind | Lines |
|---|---|---|
| `_Job` | constant | 15 |
| `_exec_main` | function | 18–47 |
| `_run_job` | function | 50–56 |
| `_Executor` | class | 59–133 |
| `_Executor.__init__` | method | 71–83 |
| `_Executor._spawn` | method | 85–105 |
| `_Executor.submit` | method | 107–120 |
| `_Executor.abandon` | method | 122–126 |
| `_Executor.close` | method | 128–133 |
| `ThreadQueue` | class | 136–244 |
| `ThreadQueue._validate_fn` | method | 179–188 |
| `ThreadQueue._worker_ctx` | method | 190–196 |
| `ThreadQueue._close_worker_ctx` | method | 198–200 |
| `ThreadQueue._execute` | method | 202–244 |

### `processqueue.py` (§3.12)

| Symbol | Kind | Lines |
|---|---|---|
| `_run_callable` | function | 35–46 |
| `_await` | async function | 49–51 |
| `_send_safe` | function | 54–62 |
| `_pool_main` | function | 65–106 |
| `_Slot` | class | 109–211 |
| `_Slot.__init__` | method | 119–133 |
| `_Slot.ensure` | method | 135–150 |
| `_Slot.terminate` | method | 152–161 |
| `_Slot.reap` | method | 163–179 |
| `_Slot.close` | method | 181–184 |
| `_Slot._close_locked` | method | 186–211 |
| `ProcessQueue` | class | 214–384 |
| `ProcessQueue.__init__` | method | 260–294 |
| `ProcessQueue._validate_fn` | method | 296–303 |
| `ProcessQueue._worker_ctx` | method | 305–308 |
| `ProcessQueue._close_worker_ctx` | method | 310–313 |
| `ProcessQueue._execute` | method | 315–338 |
| `ProcessQueue._exchange` | method | 340–384 |

### `shortcuts.py` (§3.13)

| Symbol | Kind | Lines |
|---|---|---|
| `amap` | async function | 18–60 |
| `tmap` | function | 63–82 |
| `pmap` | function | 85–108 |

### `loop.py` (§3.14)

| Symbol | Kind | Lines |
|---|---|---|
| `_uvloop_available` | constant | 13 |
| `_check_uvloop` | function | 16–26 |
| `run` | function | 29–56 |

### `__init__.py` (§3.15)

| Symbol | Kind | Lines |
|---|---|---|
| `__all__` | constant | 32 |

## Appendix E: glossary

| Term | Meaning in osiiso |
|---|---|
| **Attempt** | One execution of a task's callable. A task makes `1 + retries` attempts at most. |
| **Runner** | The per-task `asyncio.Task` that `AsyncQueue` runs the attempt loop in, so one task can be cancelled without killing its worker. |
| **Worker** | A coroutine (async) or thread (sync) that pulls tasks from the ready queue. |
| **Execution thread** | `ThreadQueue`'s long-lived thread per worker, which actually calls task code; replaced after an abandoned attempt. |
| **Slot** | `ProcessQueue`'s per-worker subprocess plus its pipe (`_Slot`). |
| **Sentinel** | A `_Task` with `fn=None` and `priority=inf` that tells one worker to exit. |
| **Waiting / active** | A task registered in `_waiting` (not yet claimed) / in `_runners` or `_active` (running). |
| **Claim** | A worker popping a task from `_waiting`; whoever pops first owns the task. |
| **Withdraw** | Cancelling a waiting task: remove it from `_waiting` and leave its queue entry stale. |
| **Stale entry** | A ready-queue or heap entry whose task is no longer in `_waiting`; skipped when popped. |
| **Abort** | Halt plus cancel what is cancellable (`_abort(kill)`); used by timeouts, `fail_first`, forced shutdown, `cancel()`, and `reset()`. |
| **Kill** | The abort flag that also cancels `must_complete` tasks. |
| **Halt** | The flag meaning "cancel ordinary work instead of running it, and refuse new submissions". It does **not** stop spawning. |
| **Drain** | Let outstanding work finish before stopping (graceful shutdown). |
| **Detached** | A task that runs normally but is left out of `RunSummary`. |
| **Summary window** | The slice `_results[idx:]` that one `run()` summarises. |
| **Restored handle** | An already-succeeded handle built from a checkpoint hit; `attempts == 0`, never enqueued. |
| **Namespace / key** | The checkpoint's partition (default: the callable's name) and the per-input identity (default: canonical JSON). |
| **Inside** | `_SyncQueue._local.inside`: set on the queue's own worker and execution threads, and used to detect reentrant submissions. |
