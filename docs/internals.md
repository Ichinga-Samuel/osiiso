# Codebase Walkthrough

This is the onboarding guide for developers working **on** osiiso (as opposed
to *with* it).  It explains every module, class, method, constant, and state
variable in the library, how they connect, and the invariants that keep the
whole thing correct.  Read it top to bottom once; afterwards each section
works as a reference.

The library is ~4,000 lines (about half of them docstrings) across 15 modules
in `src/osiiso/`.  Nothing here is generated — every line is hand-written and
intended to be read.

---

## 1. The mental model

osiiso is one queue API implemented on three execution backends:

| Queue | Executes work on | Use case |
|---|---|---|
| `AsyncQueue` | coroutines on one asyncio event loop | async I/O |
| `ThreadQueue` | worker threads | blocking I/O, sync SDKs |
| `ProcessQueue` | a pool of persistent subprocesses | CPU-bound work |

Everything in the library hangs off five nouns:

- **Task** — one unit of work: a callable + args + options.  Internally a
  `_Task` record; never exposed to users.
- **Handle** — the user's view of one submitted task (`TaskHandle` /
  `SyncTaskHandle`).  Await it, block on it, cancel it, attach callbacks.
- **Options** — an immutable `TaskOptions` bundle (priority, retries,
  timeout, scheduling, …) resolved once at submit time.
- **Result** — an immutable `TaskResult` produced exactly once per task, plus
  the aggregate `RunSummary` produced per `run()`.
- **Queue** — the machine that turns submitted tasks into results: workers,
  a priority queue, a scheduler for delayed tasks, a retry engine, a rate
  gate, and lifecycle management (start / run / shutdown / reset).

The core design decision: **all control-plane logic is shared**.  There is
one submission plane (`core._SubmitPlane`), one base for configuration and
bookkeeping (`core._QueueBase`), one sync engine (`sync._SyncQueue`) that both
`ThreadQueue` and `ProcessQueue` plug into, and one async engine
(`AsyncQueue`) that mirrors the sync engine's structure method-for-method.
`SharedQueue` is `AsyncQueue` with a thread-safe submission plane.  A backend only answers one question: *"how do I execute a
single attempt of a single task, and how do I interrupt it?"*

### Module dependency graph

```mermaid
graph TD
    EX[exceptions.py] --> RES[result.py]
    RES --> HND[handle.py]
    HND --> GRP[group.py]
    RES --> GRP
    OPT[options.py] --> CORE[core.py]
    CP[checkpoint.py] --> CORE
    EX --> CORE
    HND --> CORE
    GRP --> CORE
    CORE --> AQ[asyncqueue.py]
    CORE --> SY[sync.py]
    AQ --> SQ[sharedqueue.py]
    SY --> TQ[threadqueue.py]
    SY --> PQ[processqueue.py]
    AQ --> SC[shortcuts.py]
    TQ --> SC
    PQ --> SC
    CP --> SC
    LP[loop.py]
    SQ --> INIT[__init__.py]
    SC --> INIT
    LP --> INIT
```

Arrows point from dependency to dependent (only the most direct edges are
drawn).  The layering is strict: leaf modules (`exceptions`, `options`,
`result`, `handle`, `group`, `checkpoint`) know nothing about queues; `core`
knows about options, handles, groups, and checkpoints but not about any
concrete queue; the queues know about everything below them; `shortcuts` and
`__init__` sit on top.

### Life of a task (the 60-second version)

1. `q.submit(fn, *args, retries=2)` → `resolve_opts` merges the keyword
   overrides into a `TaskOptions` → `_enqueue` builds a `_Task` (with a fresh
   handle), increments the **outstanding counter**, and either puts the task
   on the **ready priority queue** or, if it has a `delay`/`run_at`, hands it
   to the **scheduler** (a loop timer or the timer thread).
2. A **worker** (coroutine or thread) pulls the task off the ready queue and
   runs the **attempt loop** (`_attempts`): rate-gate → run one attempt →
   on exception, maybe retry with backoff → produce exactly one outcome.
3. The outcome goes through **`_record`**: the handle is resolved, the
   `TaskResult` is appended, and the outstanding counter is decremented.
   Done-callbacks run only after that accounting, and — once callback-driven
   submissions settle — the **idle signal** fires.
4. `await q.run()` / `q.run()` is, at heart, "wait for the idle signal (with
   an optional timeout), then stop the workers and slice the results
   collected during this run into a `RunSummary`."

Keep two invariants in mind while reading everything below; the entire
design is built on them:

!!! important "Invariant 1 — `_waiting` is the source of truth"
    A not-yet-finished task is either **waiting** — registered in
    `_waiting: dict[task_id, _Task]` — or **active** — in `_runners` (async)
    / `_active` (sync).  A waiting task also sits physically in one place:
    `_dormant` (async, scheduled before the queue starts), `_timers` (async,
    armed on a loop timer), `_later` (sync scheduled heap), or `_ready` (the
    priority queue).  Those physical containers may hold **stale** entries:
    cancelling a waiting task just withdraws it from `_waiting` (O(1)), and
    whoever later pops the stale entry — a worker, the timer thread — finds
    it missing from `_waiting` and drops it.  Workers *claim* a task by
    popping it from `_waiting`; whoever pops it first owns it.

!!! important "Invariant 2 — every task is recorded exactly once"
    Every task ends in exactly one `_record(handle, result)` call.
    `_record` is guarded by `handle._store_result()` returning `None` on a
    second call, so even if two code paths race to finish the same task
    (e.g. a cancel racing a completion), the outstanding counter is
    decremented exactly once.  If you ever add a new completion path, it
    **must** go through `_record`.

---

## 2. `exceptions.py` — the error hierarchy

Four exceptions, one root:

```
OsiisoError (Exception)
├── ClosedError       submit()/map()/group() on a closed or halting queue
├── QueueFullError    AsyncQueue.submit() when `size` outstanding tasks exist
└── ExecutionError    tasks failed (or were cancelled) during execution
```

`ExecutionError.__init__(results)` stores the offending `TaskResult`s as a
tuple on `self.results` and builds its message by **counting statuses**:
results with `status == "failed"` count as failed, everything else as
cancelled — producing `"2 task(s) failed; 1 task(s) cancelled"`.  An empty
list yields the fallback `"0 task(s) failed"`.

It is raised from three places: `RunSummary.raise_for_errors()` (which
`run(strict=True)` calls), `group.values()` (which passes
`include_cancelled=True`), and therefore also the `amap`/`tmap`/`pmap`
shortcuts.

`ClosedError` and `QueueFullError` are raised only from `_enqueue`
implementations.  Note the asymmetry: a *bounded sync queue blocks* instead
of raising `QueueFullError`, because a thread can wait; a coroutine calling
the synchronous `submit()` cannot.

---

## 3. `options.py` — `TaskOptions`

`TaskOptions` is a `@dataclass(frozen=True, slots=True)` — immutable and
compact.  Immutability matters: one options object is shared by every task
in a `map()`/`group()` call, and the `_Task` dataclass uses a single shared
default instance, so nothing may ever mutate one.

### Fields

| Field | Default | Consumed by |
|---|---|---|
| `priority` | `3` | `_Task` ordering (lower runs first) |
| `must_complete` | `False` | every cancellation decision (see §13) |
| `timeout` | `None` | per-**attempt** limit in `_attempts`/`_execute` |
| `retries` | `0` | attempt loop: total attempts = `1 + retries` |
| `retry_delay` | `0.0` | sleep before first retry |
| `backoff` | `1.0` | multiplier applied to the delay after each retry |
| `delay` | `None` | scheduler: run this many seconds from submit |
| `run_at` | `None` | scheduler: run at this `time.time()` timestamp |
| `name` | `None` | overrides the auto-derived callable name |
| `group_id` | `None` | stamped on handle/result; set by `group()` |
| `detached` | `False` | result excluded from the `RunSummary` |
| `metadata` | `None` | opaque user data copied to handle and result |

`__post_init__` validates: `priority` is a finite real number (not a `bool`;
it is compared inside the queue's heap, where one incomparable value would
break every later push and pop), `timeout > 0`, `retries >= 0`,
`retry_delay >= 0`, `backoff > 0`, `delay >= 0`, and `delay`/`run_at` mutual
exclusion.  Because
`replace()` uses `dataclasses.replace`, validation re-runs on every copy —
you cannot build an invalid options object through any path.

### Module-level helpers

- `OPTION_FIELDS: frozenset[str]` — the set of field names, computed once
  from `dataclasses.fields`.  Used to reject typos in submit kwargs.
- `_DEFAULT = TaskOptions()` — a shared default instance so the hot path
  (`submit` with no options) allocates nothing.
- `resolve_opts(opts, overrides)` — the single merge function used by every
  submission API.  Rules: no overrides → return `opts` (or `_DEFAULT`)
  immediately, the hot path; unknown override keys → `TypeError`; overrides
  with no base → construct fresh; both → `dataclasses.replace(opts,
  **overrides)` (overrides win).

---

## 4. `result.py` — `TaskResult`, `RunSummary`, `make_result`

### `TaskResult`

A frozen slots dataclass — the permanent record of one finished task.
`task_id`, `name`, `status` (the `TaskStatus` literal:
`"succeeded" | "failed" | "cancelled"`), `value`, `exception`, `attempts`,
plus a copy of the handle's metadata fields (`priority`, `must_complete`,
`group_id`, `detached`, `scheduled_for`, `metadata`) and timing
(`created_at`, `started_at`, `finished_at`, `duration`, all
`time.perf_counter()` based).  `message` is a short human string
(`"cancelled before execution"`, the stringified exception, …).

`started_at is None` means the task never began (cancelled while queued), in
which case `duration` is `0.0`.

### `make_result(handle, status, *, value, exception, message)`

The only factory for `TaskResult`s.  It snapshots `time.perf_counter()` as
`finished_at`, reads the private `handle._started_at`, and copies every
metadata field off the handle.  All queue code calls this — never construct
a `TaskResult` by hand inside engine code, or you will miss a field.

### `RunSummary`

The aggregate for one `run()` (or one `group.wait()`).  Stored fields:
`total_submitted`, `succeeded`, `failed`, `cancelled`, `timed_out`,
`duration`, `results` (ordered tuple).

Derived accessors — all trivial filters over `results`:

- properties `errors` (failed), `values` (succeeded values, result order),
  `ok` (`failed == cancelled == 0 and not timed_out`);
- methods `successes()`, `cancellations()`, `by_task_id()`, `by_name()`,
  `by_group()` (the latter two use `defaultdict(list)` then freeze to
  tuples);
- `raise_for_errors(include_cancelled=False)` — raises `ExecutionError` with
  the failed (and optionally cancelled) results;
- `display()` — a formatted stdout report used by examples;
- `from_results(results, *, run_start=None, timed_out=False)` — the
  classmethod factory every producer uses; it `Counter`s the statuses and
  computes `duration` from `run_start`.  Every producer passes `run_start`;
  without it, `duration` is the span of the results themselves (earliest
  `created_at` to latest `finished_at`), so callers can summarise a list of
  results they already hold.

**Detached tasks never reach a `RunSummary`**: the queues filter
`r.detached` out of the window before calling `from_results` (see the `run()`
walkthroughs below).  They still appear in `queue.results`.

---

## 5. `handle.py` — the two handle flavours

Handles are the concurrency-sensitive heart of the library: they are written
by worker threads/coroutines and read by arbitrary user threads.  The design
is a **template method** pattern: `_BaseHandle` owns all state and the
finish protocol; subclasses only customise *how waiters are woken*.

At module level: `TaskState = Literal["pending", "running", "retrying",
"succeeded", "failed", "cancelled"]` — every value `handle.status` can take.
The first three are live states; the final three are exactly `TaskStatus`
from `result.py`, so a finished handle's status always equals its result's
status.  The module also has its own `logger` (`osiiso.handle`), used to
report swallowed done-callback exceptions.

### `_BaseHandle`

Slots (public attributes are set once at construction and never mutated):
`task_id`, `name`, `priority`, `must_complete`, `created_at`, `group_id`,
`detached`, `scheduled_for`, `metadata` — plus private state `_attempts`,
`_cancel_fn`, `_lock` (a `threading.Lock`), `_result` (starts `None`),
`_status`, `_started_at`, `_callbacks` (lazily-created list).

Two class attributes let subclasses pick ecosystem-appropriate exceptions:

- `_pending_error` — raised by `result()`/`exception()` before completion.
  `RuntimeError` for sync, `asyncio.InvalidStateError` for async.
- `_cancelled_error` — raised by `value()` for a cancelled task.
  `asyncio.CancelledError` for async, `concurrent.futures.CancelledError`
  for sync.  (Since Python 3.8 these are distinct classes: asyncio's derives
  from `BaseException`, the `concurrent.futures` one from `Exception`.  That
  is why it is configurable at all.)

Reader methods:

- `status` / `attempts` — plain attribute reads (atomic in CPython, no lock).
- `done()` — `self._result is not None`.  A single reference read; no lock
  needed.
- `cancelled()` — done and status `"cancelled"`.
- `result()` — the `TaskResult` or `_pending_error`.
- `exception()` — `result().exception` (so it also raises if pending).
- `value()` — the success value; re-raises the task's exception on failure,
  raises `_cancelled_error(message)` on cancellation.
- `cancel()` — returns `False` if already done, otherwise delegates to
  `_cancel_fn(task_id)`, which the owning queue installed at construction
  (it is the queue's `_cancel_task` bound method).  The handle itself never
  knows *how* cancellation works.
- `__repr__` — `TaskHandle('fetch', status='running', id=3f2a9c1b)`-style;
  reads only atomic attributes, so it is safe to log from any thread at any
  time.
- `add_done_callback(fn)` — under `_lock`: if unfinished, append to
  `_callbacks`; if already finished, release the lock and invoke immediately.
  Callbacks receive **the handle**, run in whatever thread resolves the task,
  and have exceptions logged-and-swallowed by `_invoke_callback`.

Writer methods (called only by queue engine code):

- `_mark_running()` — increments `_attempts`, sets status `"running"`, and
  records `_started_at` on the **first** attempt only.
- `_mark_retrying()` — status `"retrying"` (attempts unchanged; the next
  `_mark_running` increments).
- `_store_result(result)` — the linchpin. Under `_lock`, return `None` when
  already finished; otherwise store the result, set the final status, detach
  the callback list, and call the waiter hooks. The queue receives those
  callbacks so it can update its own counters before invoking user code.
- `_mark_finished(result) -> bool` wraps `_store_result` for standalone and
  restored handles, invoking callbacks immediately and returning `True`
  exactly once per handle.

### `TaskHandle` (async)

Adds `_waiters: set[asyncio.Future]` and a `_resolved` staging tuple.

- `__await__` delegates to `wait()`, so `await handle` works.
- `wait()` — fast path returns `_result` if set; otherwise creates a future
  on the *caller's* running loop, registers it in `_waiters` under the lock
  (re-checking `_result` inside the lock to close the race), awaits it, and
  discards it in a `finally`.  Multiple coroutines — even on different
  loops — can wait concurrently.
- `_finish_locked()` snapshots the waiter set into `_resolved` and clears it
  (still under the lock, so no new waiter can slip in unresolved).
- `_finish_unlocked()` walks the snapshot.  A waiter on the loop running in
  the *current* thread — the common case, an `AsyncQueue` resolving its own
  task — is resolved directly; every other waiter gets
  `loop.call_soon_threadsafe(_resolve, waiter, result)` **on its own loop**,
  which is why a background thread (the sync engine, a `SharedQueue`
  producer's loop) can safely complete a handle an event loop is awaiting.
  Resolving same-loop waiters directly saves a self-pipe write per awaited
  task.  Waiters whose loop is closed or that are already done are skipped;
  `RuntimeError` from a shutting-down loop is tolerated.
- Module-level `_resolve(waiter, result)` sets the future's result if it is
  not already done (it may have been cancelled by the awaiting code).

### `SyncTaskHandle` (blocking)

Adds `_cond = threading.Condition(self._lock)` — note it *wraps the same
lock* the base class uses, so `_mark_finished`'s locked section and the
condition share one mutex.

- `wait(timeout=None)` — `cond.wait_for(lambda: self._result is not None)`;
  raises `TimeoutError` on expiry.
- `_finish_locked()` — `cond.notify_all()` (legal because the base holds the
  lock at that point).

---

## 6. `core.py` — the shared engine parts

Everything in this module is private (`_`-prefixed) except `BoundTask`,
which users receive from the `@q.task()` decorator.

### Constants and small helpers

- `logger = getLogger("osiiso")` — the library-wide logger.  Engine code
  never raises out of callbacks; it logs here instead.
- Type aliases used across every queue signature:
  `FailPolicy = Literal["continue", "fail_first"]`,
  `QueueMode = Literal["finite", "infinite"]`,
  `TimeoutPolicy = Literal["cancel", "complete"]`.
- `_callable_name(fn)` — a display name: for a bare awaitable, the coroutine
  code object's name (`cr_code.co_name`); otherwise `fn.__name__`, looking
  through `functools.partial` (so `map()` over dict entries, which wraps `fn`
  in a partial, still names tasks after `fn`); otherwise the type name.
  `TaskOptions.name` overrides it.  It also supplies default checkpoint
  namespaces, which is why seeing through partials matters.
- `_is_async_callable(fn)` — a coroutine function (including a partial of
  one) or an object whose `__call__` is `async def`.  `AsyncQueue` awaits
  these directly, and `ThreadQueue` rejects them.
- `_auto_limit(per_cpu, floor)` — the auto-scaling ceiling,
  `max(floor, min(32, cpu_count * per_cpu))`.
- `_schedule_target(opts)` — converts scheduling options to an **absolute
  `time.perf_counter()` target**: `delay` → `now + delay`; `run_at` (a
  wall-clock `time.time()` value) → `now + max(0, run_at - time.time())`;
  neither → `None`.  Everything downstream deals only in monotonic targets.
- `_emit(cb, *args)` — invoke an optional user callback
  (`on_start`/`on_complete`/`on_retry`), logging any exception.  The rule it
  enforces: **user callbacks can never crash the engine**.
- `_check_run_args(timeout, fail_policy)` — validates run-level overrides
  before the queue mutates its lifecycle state.  (Constructor validation
  lives in `_QueueBase.__init__`.)
- `_fan(fn, entry)` — the element-interpretation rule for `map()`/`group()`:
  a `Mapping` becomes `functools.partial(fn, **entry)` with no args, a
  `tuple` is splatted as positional args, anything else is a single arg.
- `_group_entry(entry)` — splits a heterogeneous `group()` entry into
  `(callable, args)`, raising `TypeError` for a non-tuple or empty entry.
- `_call_keyable(fn, args)` / `_bound_value(v)` — the JSON-encodable
  checkpoint stand-in for a heterogeneous entry (§12).
- `_default_namespace(fn)` — the callable's name, refusing a lambda (§12).
- `_require_room(needed, room)` — raises `QueueFullError` when a batch does
  not fit on a bounded `AsyncQueue`.

### `_Task` — the queue entry

```python
@dataclass(order=True, slots=True)
class _Task:
    priority: float
    seq: int
    fn: Any = field(compare=False, default=None)
    args: tuple = field(compare=False, default=())
    opts: TaskOptions = field(compare=False, default=TaskOptions())
    handle: Any = field(compare=False, default=None)
```

Only `priority` and `seq` participate in ordering, so the priority queues
sort by `(priority, seq)`: lower priority number first, FIFO within a
priority.  `seq` comes from the queue's `itertools.count()`, is unique, and
therefore guarantees `fn`/`handle` are **never compared** (they may not be
comparable).

**Sentinel protocol:** a `_Task` whose `fn is None` is a worker-stop
sentinel.  `_stop_task(seq)` builds one with `priority=float("inf")` so it
sorts *after all real work* — a stopping worker always drains real tasks
first.  Every consumer of the ready queue checks `if t.fn is None` before
touching `t.handle`.

### `_RateGate` — the rate limiter (GCRA)

A thread-safe Generic Cell Rate Algorithm implementation in ~15 lines.
State: `_interval = 1 / rate`, `_tau = (burst - 1) * _interval` (the burst
allowance), `_tat` (theoretical arrival time of the next slot), and a lock.

`reserve()` books the next slot and returns **how long the caller must
sleep** before starting:

```python
now = perf_counter()
tat = max(self._tat, now)          # never book slots in the past
self._tat = tat + self._interval   # consume one slot
return max(0.0, tat - self._tau - now)
```

Consequences: after an idle period the first `burst` calls return `0.0`
(they fit inside `_tau`); sustained callers are spaced exactly `_interval`
apart; the gate itself never sleeps or blocks — callers sleep in their own
cancellable way (async `sleep`, or `cancel_ev.wait(pause)` in the sync
engine).  One gate instance is shared by all of a queue's workers, so `rate`
is a *queue-wide* attempts-per-second cap, and it is consulted **per
attempt** (a retry consumes a new slot — deliberate, since the usual reason
for a rate limit is an API quota).

### `_SubmitPlane` — the shared submission API

The mixin every queue inherits.  It is generic —
`_SubmitPlane[H, G]` over the handle and group types — so
`AsyncQueue.submit()` is typed to return a `TaskHandle` and
`ThreadQueue.group()` a `SyncTaskGroup`, with no casts.  It requires from
the concrete class:

- `_handle_cls` / `_group_cls` class attributes (which handle/group flavour
  to construct);
- `self._counter` (an `itertools.count`) for sequence numbers;
- `_enqueue(fn, args, opts) -> handle` — the backend's admission logic;
- `_cancel_task(task_id) -> bool` — the backend's cancellation entry point
  (installed on every handle as its `cancel_fn`).

What it provides:

- `_make_handle(fn, opts, cancel_fn, scheduled_for)` — the one place a
  handle is built (fresh `uuid4().hex` id, resolved name, metadata copied
  from opts).
- `_new_task(fn, args, opts)` — `_make_handle` with
  `cancel_fn=self._cancel_task` and `scheduled_for` from `_schedule_target`,
  wrapped in a `_Task` with the next sequence number.
- `_batch(call, *args)` — the hook every multi-task submission goes through.
  Here it just calls `call(*args)`; `SharedQueue` overrides it to marshal the
  whole batch onto its loop in one round-trip.
- `_room()` — the free slots when a full queue *raises* rather than blocks
  (`AsyncQueue` with `size`), else `None`.  `_map`, `_group`, and
  `_enqueue_tracked` check a batch against it before submitting anything, so
  a bounded `AsyncQueue` admits a whole batch or none of it.  Sync queues
  return `None`: they block instead, which is its own backpressure.
- `submit(fn, /, *args, opts=None, **overrides)` —
  `resolve_opts` + `_enqueue`.  Note `fn` is positional-only so a task
  callable named `opts` can't collide, and keyword arguments for the *task*
  are deliberately not supported (use `functools.partial`) so that all
  keywords unambiguously mean option overrides.
- `map(fn, iterable, *, opts=None, checkpoint=None, key=None,
  namespace=None, **overrides)` — resolves options, then
  `_batch(self._map, ...)`.  `_map` streams one `_enqueue` per element via
  `_fan` (on a bounded `AsyncQueue` it first takes at most `room + 1` inputs,
  so an overflowing batch is refused whole; with a checkpoint it materialises
  the inputs and goes through `_enqueue_tracked`, §12); returns the handles in
  input order.
- `group(tasks, iterable=None, *, group_id=None, ...)` —
  `_batch(self._group, ...)`, two calling forms.  With `iterable`, `_group`
  delegates to `_map`.  Without, `tasks` must be an iterable of
  `(callable, *args)` tuples; **every entry is validated before anything is
  submitted**, so a bad entry raises `TypeError` with nothing enqueued.  It
  resolves a group id (explicit argument, or
  `opts.group_id`, or a generated `group-<n>` from `_group_ids`, a counter
  that `reset()` does not restart, so generated ids stay unique for the
  queue's life) and
  stamps it into the effective options so every handle and result carries
  it, then returns `self._group_cls(gid, handles)`.
- `task(opts=None, **overrides)` — the decorator; returns a function that
  wraps the callable in a `BoundTask`.

### `BoundTask`

A tiny callable proxy (generic over the same `H`, `G` as its queue) stored
where the decorated function used to be.  It
holds `(_fn, _q, _opts)`; calling it submits to the queue (per-call keyword
overrides are re-resolved on top of the bound options); `.map(iterable)` and
`.group(iterable)` delegate to the queue's methods with `opts=self._opts`;
`__name__`/`__repr__` are provided so it still looks like the original
function in logs.

### `_QueueBase` — configuration and bookkeeping

`_QueueBase[H, G](_SubmitPlane[H, G])` holds everything both engines share,
so neither re-declares it:

- `__init__` validates the constructor arguments every queue accepts
  (`size`, `workers`, `timeout`, `rate`, `burst`, and the `mode` /
  `fail_policy` / `on_timeout` literals) and stores the configuration:
  `_workers`, `_auto_limit`, `_size`, `_timeout`, `_mode`, `_fail_policy`,
  `_on_timeout`, `_gate`, and the three hooks.  It also creates `_results`
  and the `_waiting` registry (Invariant 1).
- `_reset_state()` (re)initialises the per-lifecycle counters and flags —
  `_counter`, `_wids`, `_outstanding`, `_accepting`, `_halt`, `_closed`,
  `_started`, `_timed_out` — and is reused by `reset()`.
- `closed`, `results`, and `clear_results()` — the introspection both
  engines expose identically.
- `_target_workers()` — a fixed `_workers` wins; otherwise
  `max(floor, min(_auto_limit, _backlog()))`, where `floor` is 1 in infinite
  mode (a service queue always has someone listening) and each engine's
  `_backlog()` counts tasks that are ready or running (scheduled ones
  excluded, stale entries never counted).
- `_check_accepting()` — the `ClosedError` guard every `_enqueue` starts
  with.

---

## 7. `asyncqueue.py` — the asyncio backend

`AsyncQueue(_QueueBase[TaskHandle, TaskGroup])` with `_group_cls = TaskGroup`,
`_handle_cls = TaskHandle`.  **Everything except two explicitly thread-safe
entry points runs on one event loop**, which is why this class needs almost
no locking.

### Constructor state — the full inventory

Configuration comes from `_QueueBase` (§6), with an auto-scale ceiling of
`_auto_limit(4, 4)` = `max(4, min(32, cpu*4))`.

Task containers (Invariant 1):

| Container | Holds |
|---|---|
| `_waiting: dict[task_id, _Task]` | every admitted task not yet claimed by a worker — the source of truth |
| `_dormant: dict[task_id, _Task]` | scheduled tasks submitted before the queue started |
| `_timers: dict[task_id, TimerHandle]` | scheduled tasks armed on `loop.call_later` |
| `_ready: asyncio.PriorityQueue[_Task]` | tasks eligible to run now (plus stale entries for withdrawn ones) |
| `_runners: dict[task_id, (asyncio.Task, _Task)]` | attempts in flight |

Accounting & signalling: `_results: list[TaskResult]` (append-only, sliced
per run), `_outstanding: int` (the counter), `_idle: asyncio.Event`
(created **set**, cleared on enqueue, set when outstanding hits 0),
`_wake: asyncio.Event` (set by `shutdown()`; what an infinite-mode `run()`
waits on).  `_new_primitives()` creates `_ready`, `_idle`, and `_wake`, and
runs again in `reset()` so a reset queue can move to a new event loop.

Workers: `_worker_tasks: dict[wid, asyncio.Task]`, ids from `_wids`.

Flags — the state machine (§13 has the full glossary): `_accepting`,
`_halt`, `_closed`, `_started`, `_running`, `_timed_out`.

Loop binding: `_loop`, `_loop_tid` (the loop thread's `get_ident()`), and
`_bind_lock` — the *only* lock in the class, guarding `_bind_loop` because
`cancel()` may read `_loop` from a foreign thread.

### Introspection

`active_count = len(_runners)`; `pending_count = _outstanding - active`
(so it includes scheduled tasks); `closed`; `results` (tuple snapshot);
`stats` adds `scheduled = len(_timers) + len(_dormant)`, `completed`,
`workers`.

### `start()`

Raises `ClosedError` if closed.  Binds the running loop (`_bind_loop`
refuses to switch loops while workers or runners exist), clears
`_halt`/`_timed_out`, sets `_started`, **arms every dormant scheduled task**
(swap-and-iterate so `_arm` can't re-append), and spawns workers.  It is
idempotent and is called by `run()` and `__aenter__`.

### `join()` and `clear_results()`

`join()` is the minimal wait: start the queue if needed, then
`await _idle.wait()` — no timeout, no summary, no worker teardown.  It is
what you use in an infinite-mode service to wait for a quiet moment without
ending the run.  `clear_results()` empties the accumulated `_results` list
so a long-lived queue does not grow without bound; call it *between* runs —
a `run()` in flight slices `_results` by the index it captured at entry, so
clearing mid-run would skew that window.  (Both exist with identical
semantics on the sync engine, §8.)

### The scheduler: `_arm` / `_release`

`_enqueue` routes a task with a future `scheduled_for` here instead of the
ready queue.  Pre-start (no loop yet) it parks in `_dormant`; otherwise
`loop.call_later(delay, self._release, t)` and the timer handle is
remembered in `_timers` so withdrawal can disarm it — a withdrawn task's
timer never fires.  `_release` (a plain loop callback) removes the timer
entry, puts the task on `_ready`, and pokes `_spawn_workers` — so a delayed
task **never occupies a worker** while waiting, and enters the priority
queue with its real priority the moment it is due.

### Admission: `_enqueue`

Order of guards matters:

1. `_closed or not _accepting or _halt` → `ClosedError`.
2. bounded and `_outstanding >= _size` → `QueueFullError` (a coroutine can't
   block here, so raising is the only sane behaviour).
3. a **bare awaitable with `retries > 0`** → `ValueError`, because a spent
   coroutine object cannot be awaited a second time — better to fail at
   submit than on the first retry.

Then: build the task, `_outstanding += 1`, `_idle.clear()`, register it in
`_waiting`, route to scheduler or ready queue, and top up workers (a no-op
until the queue has started).

### Workers and auto-scaling

`_target_workers()` (§6) sizes the pool from `_backlog()` =
waiting-and-not-scheduled + running.  `_spawn_workers` tops the pool up to
target (it never scales *down*; workers exit via sentinels at run end).  It
is called from `start`, `_enqueue`, and `_release`, and refuses to spawn
only when closed or unstarted.  It deliberately **does spawn while
halted**: after a timeout with `on_timeout="complete"`, a delayed
`must_complete` task released by its timer must still find a worker, even
if the auto-scaled pool was empty when the abort happened.

`_worker(wid)` — the loop each worker coroutine runs:

```
forever:
    t = await ready.get()
    fn is None                  → return            (sentinel)
    _waiting.pop(id) is None    → continue          (withdrawn while queued: stale entry)
    halt & not must_complete    → record "cancelled during shutdown"; continue
    runner = create_task(self._attempts(t)); _runners[id] = (runner, t)
    await runner    — CancelledError:
                        runner.cancelled() → swallow (task-level cancel)
                        else → cancel runner, re-raise (the *worker* was cancelled)
    finally: _runners.pop(id)
             handle not done → record "cancelled"
```

The **runner-task pattern** is the key trick: the attempt loop runs as its
*own* `asyncio.Task`, so `handle.cancel()` can `runner.cancel()` and the
`CancelledError` interrupts *anything* inside the attempt — the user
coroutine, a retry sleep, or a rate-gate sleep — while the worker itself
survives and moves on.  The `runner.cancelled()` check disambiguates "the
task was cancelled" (normal, keep working) from "someone cancelled the
worker" (propagate).

The worker is also the **supervisor of last resort**.  A runner cancelled
before its first step never enters `_attempts` at all — Python throws the
`CancelledError` into the coroutine before its body (and its `try`) begins —
so it would never record a result, and `run()` would wait forever.  This is
not hypothetical: under `fail_first`, a failure aborts sibling runners that
were created in the same loop iteration.  The `finally` records such a task
as cancelled; Invariant 2 makes that harmless when the runner did record.

### The attempt loop: `_attempts(t)`

Runs as the runner task.  Per attempt:

1. Rate gate: `pause = gate.reserve()`; sleep if positive (cancellable).
2. `handle._mark_running()`, `_emit(on_start, handle)`.
3. `value = await asyncio.wait_for(self._call(t), opts.timeout)` —
   `wait_for(..., None)` is a plain await, so one code path serves both.
   On timeout, `wait_for` cancels the inner call and raises the *builtin*
   `TimeoutError`, which the next line treats as an ordinary failure.
4. `except Exception as exc`: retriable iff `attempts <= retries` **and**
   not (`halt` and not `must_complete`) — i.e. shutdown/abort suppresses
   further retries for ordinary tasks.  If retriable: `_mark_retrying`,
   `_emit(on_retry, h, exc)`, sleep `delay` then `delay *= backoff`,
   continue.  Otherwise record `"failed"`.
5. Success records `"succeeded"`.
6. The whole loop is wrapped in `except asyncio.CancelledError:` → record
   `"cancelled"` **and re-raise** (re-raising keeps
   `runner.cancelled() == True`, which the worker relies on).

Attempt-counting convention: `_mark_running` increments first, so on the
first failure `attempts == 1` and `1 <= retries` means "retries remain".
Total attempts = `1 + retries`.

### `_call(t)` — callable dispatch

Bare awaitable → `await` it.  Async callable (`_is_async_callable`: a
coroutine function, a `functools.partial` of one, or an object with an
`async def __call__`) → call and await.  Plain sync callable → `asyncio.to_thread(fn, *args)` so
it cannot block the loop; if that returns an awaitable, await it too.

### `_record(h, result)` — the single completion sink

```python
callbacks = h._store_result(result)
if callbacks is None: return                   # Invariant 2
self._results.append(result)
self._outstanding -= 1
if failed and fail_policy == "fail_first" and not self._halt:
    self._abort(kill=False)                    # spare must_complete
h._invoke_callbacks(callbacks)                 # accounting is now visible
if self._outstanding <= 0: self._idle.set()
_emit(self._on_complete, result)
```

`fail_first` is implemented *here* — the first failure aborts everything
cancellable, and the `not self._halt` guard stops the abort from recursing
(the abort itself records cancellations, which re-enter `_record`).

### `run(timeout=None, *, strict=False, fail_policy=None)`

Single-flight (`_running` guard → `RuntimeError`).  Snapshots
`idx = len(_results)` so the summary covers only *this* run's window, saves
and optionally overrides the fail policy, then:

- **finite** mode waits `_idle.wait()`; **infinite** waits `_wake.wait()` —
  both through `asyncio.wait_for(waiter, effective_timeout)`.
- On `TimeoutError`: set `_timed_out`, `_abort(kill = on_timeout=="cancel")`,
  then `await _idle.wait()` — with `"cancel"` everything is being cancelled
  and records quickly; with `"complete"` the wait lasts until spared
  `must_complete` tasks finish.
- Workers are stopped when the run owns them: always in finite mode, and in
  infinite mode only on the timeout path (a graceful `shutdown()` stops them
  itself).
- `finally`: slice `_results[idx:]`, **filter out detached results**, build
  the `RunSummary`, and reset `_timed_out`/`_halt`/`_running`/fail policy —
  so a queue is immediately reusable for another submit/run cycle.
- `strict` calls `summary.raise_for_errors()` after cleanup.

### `shutdown(*, force=False)`

Already closed → just set `_wake` (idempotent).  **Force**: stop accepting,
`_abort(kill=True)` — kills everything including `must_complete`.
**Graceful**: if there is outstanding work but the queue never started,
start it (you can submit-then-shutdown without ever calling run); stop
accepting; `await _idle.wait()` — *this* is the drain guarantee: every
queued, scheduled, and running task completes; then set `_halt`.  Both paths
then stop workers, set `_closed`, and set `_wake` (releasing an
infinite-mode `run()`).

`__aenter__`/`__aexit__` = `start()` / `shutdown(force=exc_type is not None)`
— a clean block drains, an exception cancels.

### `cancel()` — the panic button, callable from any thread

Three cases: called on the loop thread → `loop.create_task(shutdown(force=True))`
(returned so the caller may await it); called from a foreign thread while
the loop runs → `asyncio.run_coroutine_threadsafe(...)` (returns the
concurrent future); no running loop at all → do it synchronously
(`_abort(kill=True)`, mark closed) — safe because with no loop there are no
runners or armed timers to race with.

### `reset()`

Guards: not during `run()`, and not while worker tasks exist (call
`shutdown()` first — resetting under parked workers would leak them).  Then
`_abort(kill=True)` records anything still pending as cancelled (their
handles resolve — nothing is left dangling), and all state is zeroed:
results, `_reset_state()`, fresh loop primitives via `_new_primitives()`,
and the loop binding (so the queue can be reused on a different loop).

### Cancellation plumbing: `_cancel_task` → `_cancel_local`

`_cancel_task` is what every handle's `cancel()` calls.  If invoked from a
non-loop thread while the loop runs, it hops onto the loop with
`call_soon_threadsafe(self._cancel_local, task_id)` and optimistically
returns `True` — engine state may only be touched from the loop thread.

`_cancel_local` is two dictionary lookups: a **runner** is cancelled (it
records itself); a **waiting** task is withdrawn.  Nothing searches or
rebuilds a queue, so `group.cancel()` over tens of thousands of queued tasks
is linear.

### `_withdraw(t)` and `_abort(kill)`

`_withdraw` cancels a task that has not started: remove it from `_waiting`,
disarm its timer or drop it from `_dormant` if it has one, then
`_cancel_pending` (which also closes an owned bare coroutine) records it as
`"cancelled before execution"`.  Any entry it still has in `_ready` is now
stale.

`_abort` is the one-stop "stop the world" used by force-shutdown, run
timeouts, fail_first, `cancel()`, and `reset()`: set `_halt`, withdraw every
cancellable (`kill` or not `must_complete`) waiting task, and
`runner.cancel()` every cancellable in-flight attempt (those record
themselves via the runner's `CancelledError` handler, or via the worker's
supervisor `finally`).  With `kill=False`, `must_complete` tasks are spared
at every step.

### `_stop_workers()` / `_purge_ready()`

Push one `_stop_task` sentinel per live worker, `await asyncio.gather(*)`
them (`return_exceptions=True` so a crashed worker cannot wedge shutdown),
clear the dict, then `_purge_ready()` sweeps *unconsumed* sentinels and stale
entries out of the ready queue — without that sweep, a leftover sentinel
would make the next run's first worker exit instantly.

### `sharedqueue.py` — `SharedQueue`

`SharedQueue(AsyncQueue)` changes only the submission plane.  It overrides
two hooks: `_enqueue` (one task) and `_batch` (a whole `map()` / `group()`).
Both go through `_marshal(call, *args)`: on the loop thread, or before the
loop is running, it simply calls; from any other thread it schedules the
call with `loop.call_soon_threadsafe` and blocks on a
`concurrent.futures.Future` until the loop has run it, so the caller gets a
fully registered handle — or the same `ClosedError` / `QueueFullError` it
would have got on the loop thread.  The wait polls once a second only to
notice a loop that stopped before processing the call (raising
`ClosedError` instead of hanging).  A queue that is already closed is refused
on the calling thread (`_enqueue` calls `_check_accepting()` first), so that
case never needs the loop at all.  What the poll *cannot* detect is a loop
that is running but blocked waiting for the producer (a coroutine calling
`thread.join()`): both sides then wait forever.  The class docstring warns
against it.  Because `map()` / `group()` marshal once
as a batch, their inner `_enqueue` calls already run on the loop thread and
do not marshal again.

---

## 8. `sync.py` — the shared thread/process engine

`_SyncQueue(_QueueBase[SyncTaskHandle, SyncTaskGroup])` is the synchronous
mirror of `AsyncQueue`: same method names, same flags, same invariants —
re-implemented on threads.  It also carries the public constructor
signature: `ThreadQueue` inherits it unchanged, and subclasses only set the
`_auto_scale = (per_cpu, floor)` class attribute (`(4, 4)` for threads,
`(1, 1)` for processes).  Read §7 first; this section focuses on the
differences.

### `_Cancelled` and `_Ctl`

`_Cancelled(Exception)` is the internal cooperative cancel signal — raised
inside the attempt machinery, caught by `_attempts`, never user-visible.

`_Ctl` is the per-active-task control block (the sync analogue of the
runner task).  Slots:

- `cancel_ev: threading.Event` — the cancel flag; also what interruptible
  sleeps wait on (`cancel_ev.wait(delay)` returns `True` → cancelled).
- `wake: Event | None` — set by `ThreadQueue._execute` to its current
  attempt's wake event so a cancel wakes the waiting worker instantly.
- `slot` — set by `ProcessQueue._execute` to the worker's `_Slot` for the
  duration of one attempt (cleared in a `finally`), so a cancel can
  terminate the subprocess.

`interrupt()` fires all three: set `cancel_ev`, set `wake` if present,
`slot.terminate()` if present.  It is safe from any thread and is invoked by
`_cancel_task` and `_abort_tasks` — always **outside** the queue lock, since
terminating a subprocess can block.

### The locking model — read this twice

One `threading.RLock` (`self._lock`) guards **all** mutable state:
`_threads`, `_waiting`, `_active`, `_later`, `_timed`, `_results`,
`_outstanding`, `_publishing`, and every flag.
Two `Condition`s share that same lock:

- `_done_cond` — waited on by `_await_idle` (run/join/shutdown) **and** by
  bounded `_enqueue` (capacity waits).  `_record` notifies it only when a
  waiter could proceed — the queue went idle, or it is bounded and a slot
  freed — rather than on every completion, which would wake the `run()`
  thread once per task.  Shutdown and reset always notify.
- `_timer_cond` — notified when the scheduled heap `_later` changes.  Waited
  on by the timer thread.

House rules the code follows everywhere:

1. **Never call user code under the lock** — `_emit(...)` and handle callbacks
   run outside `with self._lock`. `_publishing` keeps idle waiters asleep
   during that gap, while the reduced outstanding count lets a callback
   safely submit follow-up work to a bounded queue.
2. **Never block under the lock** except via a `Condition.wait*`, which
   releases it.
3. It is an `RLock` because helper methods re-acquire it (e.g. the timer
   thread holds it via `_timer_cond` and calls `_spawn_workers`, which takes
   it again).  `Condition.wait` fully releases an RLock's recursion, so this
   is safe.

### State and constructor

Field-for-field the same as `AsyncQueue` with these swaps: `_ready` is a
`queue.PriorityQueue`; the scheduler is `_later` (a `heapq` of
`(due, seq, task)`, possibly holding stale entries) plus `_timed` (the ids
of live scheduled tasks — what `stats["scheduled"]` counts) and
`_timer_thread`; workers are real threads in `_threads`; in-flight attempts
are `_active: dict[task_id, (_Ctl, _Task)]`; idle signalling is
`_done_cond` on the outstanding counter; infinite-mode wake-up is
`_shutdown_ev: threading.Event`.  `_local` is a `threading.local` whose
`inside` flag marks the queue's own worker and execution threads —
`_inside()` is how reentrant submissions and `cancel()` detect that they
are running on the queue itself.

### Admission: `_enqueue`

Same shape as async, two differences.  First, `_validate_fn(fn)` — a
subclass hook — runs before anything (ThreadQueue rejects coroutines here).
Second, the **bounded queue blocks**: while `_outstanding >= _size`, wait on
`_done_cond`, and *re-check `_check_accepting()` after every wake* so a
submitter blocked across a shutdown gets `ClosedError` instead of hanging.
Scheduled tasks are `heappush`ed into `_later` and added to `_timed`, the
timer thread is lazy-started (`_ensure_timer` restarts it if it ever
exited), and `_timer_cond` is notified so the thread re-evaluates its next
deadline.  A submitter blocked on capacity that turns out to be one of the
queue's own threads (`_inside()`) gets `QueueFullError` instead — it would
otherwise wait for itself.

### The timer thread: `_timer_loop`

One daemon thread per queue, started on first scheduled submit.  Under
`_timer_cond` forever until `_closed`: empty heap → `wait()` (releases the
lock); head not due → `wait(due - now)`; head due → pop, and if its id is
still in `_timed` (not withdrawn meanwhile), move it onto `_ready` and top
up workers.  A withdrawn task's heap entry simply surfaces at its due time
and is dropped.  So that cancelling many far-future tasks cannot pile up
dead entries, `_drop_stale_later` rebuilds the heap whenever withdrawn
entries outnumber live ones (and the heap holds more than 64).  `shutdown()` notifies it one final time so it observes `_closed`
and exits.

### Workers: `_worker(wid)`

The worker first sets `_local.inside`, then `wctx = self._worker_ctx(wid)`
builds per-worker state — `ThreadQueue` starts its execution thread (which
runs the initializer), `ProcessQueue` returns a lazily spawned `_Slot`.
The base implementation raises `NotImplementedError`: every backend must
decide.  If
it **raises**, the worker logs, deregisters itself, and calls
`_abort(kill=True)` — a broken initializer fails the whole queue loudly
instead of letting `run()` hang with no one consuming tasks.

Each dequeued task goes through `_claim(t)`, which, **under the lock**, pops
the task from `_waiting` and registers a fresh `_Ctl` in `_active` in one
step (or records "cancelled during shutdown" if the queue is halting).
Doing both atomically closes the window where a task is in neither place:
a concurrent `handle.cancel()` either withdraws it first (the claim fails
and the worker moves on) or finds it active and interrupts it.  The
`finally` calls `_close_worker_ctx(wctx)` before deregistering.

### The attempt loop: `_attempts(t, ctl, wctx)`

Mirrors the async version with `_Ctl` in place of the runner task:

- `(ctl, t)` was registered in `_active` by `_claim`; always pop it in `finally`;
- top-of-loop `cancel_ev` check, then the rate gate — the pause is
  `cancel_ev.wait(pause)` so a cancel interrupts it;
- `value = self._execute(t, ctl, wctx)` — the **subclass contract**: run one
  attempt; return the value; raise `_Cancelled` if interrupted;
  raise `TimeoutError` on per-attempt timeout; raise anything else as the
  task's failure;
- the retriable check additionally requires `not ctl.cancel_ev.is_set()`
  (a cancel that landed mid-attempt must not trigger a retry), and the retry
  sleep is again `cancel_ev.wait(delay)`;
- `except _Cancelled` (outer) records `"cancelled"`.

### Everything else

`_record`, `_await_idle`, `_cancel_task` (active → interrupt; waiting →
withdraw from `_waiting`/`_timed` and record, after releasing the lock),
`_abort`/`_abort_tasks` (withdraw cancellable waiting tasks, then
`ctl.interrupt()` cancellable actives), `run`, `shutdown`, `reset`,
`_stop_workers` (sentinels + `join()` each worker, skipping the current
thread so `cancel()` from inside a worker can't self-deadlock),
`_purge_ready` — all structurally identical to their async twins in §7,
with `with self._lock` around state access and `threading.Event`/`Condition`
in place of asyncio primitives.  `cancel()` has one extra wrinkle: if called
from one of the queue's own threads (`_inside()`) it spawns a daemon thread
to run `shutdown(force=True)` (a worker cannot join itself) and returns that
thread.

---

## 9. `threadqueue.py` — the thread backend

`ThreadQueue(_SyncQueue)` is small: it has no constructor of its own, a
`_validate_fn` that rejects awaitables, coroutine functions, and objects with
an `async def __call__` with pointed messages ("use AsyncQueue for async work"), the worker-context hooks, and
one method of substance: `_execute`.

### The execution-thread model

The worker thread never runs the user callable directly — that would make
timeouts and cancellation impossible, since Python cannot interrupt a
thread.  Instead each worker owns an **`_Executor`**: one long-lived
execution thread that runs the worker's attempts back to back, while the
worker supervises.

- The execution thread (`_exec_main`) sets `_local.inside`, runs the
  queue's `initializer` **once, in itself** — so thread-local state the
  initializer creates (a DB connection, an HTTP session) is visible to every
  task it runs — then serves jobs from a `SimpleQueue` until it receives
  `None`.  Each job is `(fn, args, box, wake)`; `_run_job` appends
  `("v", value)` or `("e", exc)` to `box` and sets `wake`.
- `_worker_ctx(wid)` creates the executor, waiting for the initializer; an
  initializer failure propagates and aborts the queue (§8).
- `_close_worker_ctx` retires the thread and joins it (it is idle, so this
  is immediate).

Per attempt, `_execute` creates a fresh `wake` event and `box`, points
`ctl.wake` at the event, re-checks `cancel_ev` (closing the window where an
interrupt fired before the assignment), and submits the job.  The
supervisor loop then checks, in priority order:

1. `box` non-empty → the attempt finished: return the value or raise the
   captured exception.  Checking the box **first** means a completion that
   races a cancel wins — the work genuinely happened (side effects and all),
   so reporting "cancelled" would be a lie.
2. `cancel_ev` set → abandon, raise `_Cancelled`.
3. execution thread dead with an empty box → abandon, `RuntimeError`
   (belt-and-braces; the thread catches everything).
4. deadline passed → abandon, `TimeoutError`.
5. otherwise `wake.wait(remaining)` — a *single* event serves completion
   and cancellation, so there is **zero polling**: the supervisor sleeps
   until something actually happens or the exact deadline.

**Abandonment semantics** — the honest trade-off of this design: Python
cannot kill a thread, so a timed-out or cancelled attempt keeps running.
`_Executor.abandon()` **retires** its thread — the thread finishes that
attempt in the background, discards the outcome, and exits — and the next
attempt lazily starts a fresh execution thread, running the initializer
again there.  (If that re-run initializer fails, the queue is aborted, just
as at startup.)  The task's *handle* resolves immediately
(responsiveness), but the abandoned work may still burn CPU.

Why a fresh `wake` and `box` per attempt: a late interrupt aimed at a
finished attempt must never wake — or leak an outcome into — the next one.

Reusing the thread is what makes `ThreadQueue` cheap per task (no thread
spawn per attempt), and `_exec_main` drops each finished job before
blocking for the next, so an idle execution thread does not pin the last
task's arguments or result in memory.

---

## 10. `processqueue.py` — the persistent process pool

The most involved backend.  Architecture: each worker thread (a
"coordinator") owns one **long-lived subprocess** plus a duplex `Pipe`.
Tasks are pickled over the pipe per attempt; results come back the same way.
Spawn cost is paid once per worker, not once per task.  Timeouts and
cancellation `terminate()` the subprocess (the only reliable way to stop
native code) and the slot respawns for the next task.

### Child-side code (must be module-level for pickling)

- `_run_callable(fn, args)` — the child's dispatch: coroutine function →
  `asyncio.run(fn(*args))`; plain call whose *result* is awaitable →
  `asyncio.run(_await(result))`; otherwise just call.  (`_await` exists
  because `asyncio.run` requires a coroutine, and an arbitrary awaitable
  isn't one.)
- `_send_safe(conn, payload)` — `conn.send` with a fallback: if the payload
  won't pickle (user returned a lambda, an open socket…), send
  `("e", RuntimeError("task result could not be pickled: …"))` instead, and
  swallow even that failing.  The parent must never be left waiting because
  a result was unserialisable.
- `_pool_main(conn, initializer, initargs)` — the subprocess entry point:
    1. Ignore `SIGINT` (a Ctrl-C in the parent's process group must not
       nuke pool workers mid-protocol; the parent decides their fate).
    2. Run the initializer; on failure send its exception as an `("e", …)`
       message and exit — the parent surfaces it as the failure of whichever
       task triggered the spawn.
    3. Serve forever: `conn.recv()` → `EOFError`/`OSError` means the parent
       is gone, exit; any *other* recv exception means the message frame
       arrived but would not unpickle (classic case: the callable lives in
       an unimportable `__main__`) — report it back and **keep serving**
       (frames are length-prefixed, so the stream is still in sync);
       `None` is the graceful stop message; otherwise unpack `(fn, args)`,
       run, `_send_safe` a `("v", value)` or `("e", exc)`.

### `_Slot` — one worker's subprocess

Slots: the multiprocessing context, initializer args, `proc`, `conn`
(parent end), a `lock` serialising lifecycle transitions (a canceller
thread may `terminate()` while the coordinator is in `ensure()`), and
`stale`.

- `ensure()` — if the process is missing, dead, or **stale**: clean up remnants, create
  a `Pipe()`, spawn `Process(target=_pool_main, args=(child_end, init,
  initargs), daemon=True)`, start it, and **close the parent's copy of the
  child end** — essential, otherwise the parent would hold the write end
  open and never see `EOF` when the child dies.
- `terminate()` — marks the slot `stale`, then best-effort
  `proc.terminate()` if alive; called by `_Ctl.interrupt()` from arbitrary
  threads.  The stale mark matters because termination is asynchronous: a
  process that was just sent `terminate()` can still report
  `is_alive() == True`, and without the mark the next task could be sent to
  it and fail with "worker process died".
- `reap() -> exitcode` — collect a dead/killed process: `join(2s)`,
  escalate to `kill()`, capture the exit code, close pipes, null the slot.
- `close()` — graceful: send the `None` stop message, then
  `_close_locked(graceful=True)` escalates join → terminate → kill.

Pool processes are **daemonic**: if the parent dies unexpectedly they are
killed rather than orphaned in `recv()` forever.  The documented cost is
that task code cannot spawn multiprocessing children of its own.

### `ProcessQueue` proper

Constructor adds `context` (`multiprocessing.get_context()` by default —
`spawn` on Windows/macOS), and `_auto_scale = (1, 1)` caps auto-scaling at
one process per core.
`_validate_fn` rejects bare awaitables (coroutine *functions* are fine —
the child runs them).  `_worker_ctx(wid)` returns a fresh `_Slot` — deliberately
**not** running the initializer in the coordinator thread, since it belongs
in the child.  `_close_worker_ctx` closes the slot when the coordinator
exits (run end or shutdown), which is what bounds the pool's lifetime.

### `_execute(t, ctl, slot)` — one attempt over the pipe

1. Pre-checks: cancelled already → `_Cancelled`.  `slot.ensure()` (spawn
   errors propagate as this attempt's failure).  Publish `ctl.slot = slot`
   so cancellation can reach the process — `_execute` clears it again in a
   `finally`, so an interrupt that arrives after the attempt (say, during a
   retry delay) cannot kill the idle process.  `_exchange` then re-checks
   `cancel_ev` — if a cancel landed in the gap, terminate/reap and raise
   `_Cancelled`.
2. `conn.send((t.fn, t.args))` — pickling happens here; an unpicklable
   callable/argument raises immediately and becomes a normal task failure.
   An `OSError` (the child already exited — typically a failed initializer)
   is swallowed so the wait below can report the real reason: the child's
   error message, or its exit code.
3. The wait loop, fully event-driven via
   `multiprocessing.connection.wait([conn, proc.sentinel], timeout=remaining)`
   (`sentinel` is an OS handle that signals process death; `wait` works on
   both POSIX and Windows):
     - **`conn` ready** → `recv()`.  A clean message is the verdict:
       `("e", exc)` re-raises the task's exception, `("v", value)` returns.
       A recv *exception* means the child died mid-reply (e.g. terminated
       while sending): `reap()`, then `_Cancelled` if we were cancelled,
       else `RuntimeError("worker process died (exit code N)")`.
     - **sentinel ready** → the child died without replying (hard crash,
       `os._exit`, OOM-kill): same reap-then-classify logic.
     - **neither** → the per-attempt deadline expired: `terminate()`,
       `reap()`, raise `TimeoutError`.

Retries compose naturally: a failed attempt reuses the still-warm process;
a crashed/timed-out/cancelled one gets a respawn from `ensure()` on the next
attempt.  The recv-races-cancel case mirrors the thread backend: if a
result frame is already in the pipe it wins over the cancel.

---

## 11. `group.py`, `loop.py`, `shortcuts.py`, `__init__.py`

### `group.py`

Two module-level iterators plus the group classes.

- `as_completed(handles)` (async generator) — builds
  `{ensure_future(h.wait()): h}`, repeatedly `asyncio.wait(...,
  FIRST_COMPLETED)` and yields the finished handles; a `finally` cancels any
  leftover wait-futures so abandoning the generator (`break`) leaks nothing.
- `iter_completed(handles, timeout=None)` (blocking generator) — is built on
  `add_done_callback`: every handle pushes *itself* into a `queue.Queue` on
  completion (immediately if already done), and the generator performs
  `len(handles)` gets against a shared deadline, translating `queue.Empty`
  into `TimeoutError`.

`_GroupBase[H]` holds `group_id` and the immutable `handles: tuple[H, ...]`
(submission order), provides `__iter__`/`__len__`/`__repr__`, and `cancel()` (count of
accepted cancels).  `TaskGroup.wait()` awaits every handle sequentially —
order-preserving and correct since all must finish anyway — and builds a
`RunSummary`; `values()` calls
`summary.raise_for_errors(include_cancelled=True)` so a returned tuple is
*guaranteed* to align 1:1 with the inputs.  `SyncTaskGroup.wait(timeout)`
gives each handle the *remaining* share of one overall deadline.  Both
expose `as_completed()` delegating to the module functions.

### `loop.py`

`_check_uvloop()` caches import-availability in the `_uvloop_available`
module global.  `run(coro, *, use_uvloop=None, debug=False)` picks a
`loop_factory` (`uvloop.new_event_loop` when requested/available, raising
`ImportError` if explicitly required but missing) and calls
`asyncio.run(coro, debug=debug, loop_factory=factory)`.  No global
event-loop policy is ever touched.

### `shortcuts.py`

`amap`/`tmap`/`pmap` are the same five lines on different queues: construct
the queue (forwarding `workers`, `rate`, and for `pmap` also `context` /
`initializer` / `initargs`), `grp = q.group(fn, iterable, **options)` (all
remaining kwargs are TaskOptions overrides), `run(timeout=timeout)`, return
`grp.values()` — ordered, all-or-raise.  The context manager guarantees
cleanup even when `values()` raises.

### `__init__.py`

The public surface — exactly the 22 names in `__all__`: the four queues
(including `SharedQueue`), two handles, two groups,
`as_completed`/`iter_completed`, `TaskOptions`, `TaskResult`, `RunSummary`,
`Checkpoint`, the four exceptions, `run`, and the three map shortcuts.  Anything not exported here is private and may change without
notice.

---

## 12. `checkpoint.py` — completion tracking keyed by input

The only module that touches a disk the user did not ask about, and the only
one whose absence changes nothing: pass no `checkpoint=` and not a line of it
runs.

**What it is not.** It does not persist tasks.  Nothing about the callable is
written down, so there is no "recover the outstanding queue" story and no
at-most-once guarantee.  It answers exactly one question — *which inputs have I
already finished?* — and the honest failure model is **at-least-once**: the
completion is written *after* the task returns, so a crash in that window
re-runs the input.

**Why not pickle the task?**  A callable pickles as a qualified-name reference,
so closures, lambdas, and locally-defined functions cannot round-trip.  Only
`ProcessQueue` imposes that constraint today (§10); pushing it onto the other
two backends to enable persistence would be a real cost for a feature most runs
do not need.  Keying on the *input* sidesteps it entirely.

### Key derivation

`canonical_key(entry)` is `json.dumps(entry, sort_keys=True,
separators=(",", ":"))`.  Sorted keys make dict ordering irrelevant; JSON makes
the key identical across processes.  `repr()` was rejected outright — it embeds
memory addresses for most objects, so a `repr`-keyed store would silently never
match on resume, which is the worst possible failure for this feature.  A
non-encodable entry raises `TypeError` at *submit* time naming `key=`; failing
loudly beats a checkpoint that quietly does nothing.

Tuples encode as JSON lists, but `_fan` (§6) treats them differently: a
tuple is splatted into positional arguments, while a list is passed as *one*
argument.  `_task_key` therefore prefixes a list entry's key with `list:`,
which no JSON document can start with, so `(1, 2)` (key `[1,2]`) and
`[1, 2]` (key `list:[1,2]`) never restore each other's results.  Inside an
argument, tuples and lists remain indistinguishable; pass `key=` when that
matters.

### Storage

One table, `PRIMARY KEY (namespace, key)`, `WITHOUT ROWID`:

| Column | Purpose |
|---|---|
| `namespace` | isolates one fan-out from another in the same file |
| `key` | the derived input key |
| `value` | encoded return value, `NULL` when `store_values=False` |
| `encoding` | `"json"` or `"none"` — distinguishes a stored `None` from an unstored one |
| `name` | task name, purely so the table reads well in a SQLite CLI |
| `recorded_at` | **`time.time()`, not `perf_counter()`** — this row has to outlive the process that wrote it |

That last row is the whole reason a naive "just persist the queue" design is
harder than it looks: everything else in the library times with
`perf_counter()`, whose epoch is arbitrary per process (§4).

`journal_mode=WAL` + `synchronous=NORMAL` is chosen deliberately: WAL survives
process death, and `NORMAL` skips the per-commit fsync that `FULL` would pay.
The residual risk is OS/power failure, not a crashing Python process — and a
crashing process is precisely the failure this module exists for.  Commit
batching was considered and rejected: it would reopen exactly the window the
module is meant to close.

If configuring the connection fails (a `PRAGMA` or the schema), `__init__`
closes it before re-raising, so a failed construction leaks nothing.

`sqlite3` is imported **inside `__init__`**, not at module scope, so
`import osiiso` still succeeds on a Python build without it.  `core.py` imports
only `canonical_key` at module level, which is pure stdlib `json`.

### Concurrency

One connection with `check_same_thread=False` behind a `threading.Lock`.
Completions are recorded from whichever thread or loop resolved the task —
worker threads for `ThreadQueue`, the coordinator thread for `ProcessQueue`,
the event loop for `AsyncQueue` — and all three land in the parent process, so
a single lock is sufficient.  `lookup()` collects raw rows under the lock and
**decodes outside it**, since a large value's decode should not block other
workers' recording.

Batched lookups chunk at 500 keys per `IN (...)` to stay well under SQLite's
host-parameter cap.

### Integration with the submission plane

Three pieces in `core.py`, all inert without a checkpoint:

- `_task_key(entry, key_fn, keyable=None)` — user `key_fn` always sees the
  *original* entry; `keyable` is the JSON-encodable stand-in used for
  heterogeneous group entries, which carry a live callable.  `_call_keyable`
  builds it as `[callable_name, args]` (the 1.1.x shape, so old checkpoints
  still resume), or for a `functools.partial`
  `[callable_name, bound_args, bound_keywords, args]`.  Each bound value goes
  through `_bound_value`: JSON-encodable configuration (`factor=2`) is kept,
  so differently configured partials are different work, while anything
  else (a session, a client) is keyed by its type name.  It is a resource,
  not an input, and a new instance after a restart must still resume.
- `_enqueue_tracked(plan, keys, opts, cp, namespace)` — every key is derived
  (and can fail) before anything is submitted; then one batched `lookup()`,
  and per input either a restored handle or a real `_enqueue` followed by
  `cp._watch(handle, ns, key)`.
- `_restored_handle(fn, opts, hit)` — `_make_handle` with
  `cancel_fn=_never_cancels`, then `_mark_finished` with a `succeeded`
  result.  `_never_cancels` is never actually invoked, because `cancel()`
  short-circuits on `done()` (§5).

`_watch` attaches an `add_done_callback` that records **only** on
`status == "succeeded"`.  Because `add_done_callback` fires immediately for an
already-finished handle (§5), there is no race between `_enqueue` returning and
the callback being attached — which matters for the sync queues, whose workers
may already be running.

### Two invariants worth remembering

1. **A restored task never reaches `_record`.**  It is never enqueued, so
   `_outstanding` is untouched and it is absent from the queue's `_results` —
   and therefore from the `RunSummary`.  The summary describes work *performed
   this run*.  Group values come from handles (§11), so `group.values()` still
   aligns 1:1 with the input.  Code that reads `summary.values` instead will
   silently lose every restored item; this is the one sharp edge of the feature
   and is called out in the guide.
2. **Only successes are recorded.**  Failures, cancellations, and tasks that
   never ran leave no row, so the next pass retries them.  This is what lets
   `retries=` and `checkpoint=` compose: retries handle transient failure
   *within* a run, the checkpoint handles it *across* runs.

### Failure handling

Both encode/decode failures fail **safe**, toward re-running:

- an unencodable return value logs a warning and records nothing, so the input
  runs again (rather than recording a completion whose value is lost);
- an undecodable row is omitted from `lookup()` and logged, so the input runs
  again (rather than handing back garbage).

`namespace` defaults to the callable's name for the mapped forms, except for
a lambda: every lambda is named `<lambda>`, so two of them would restore each
other's results, and `_default_namespace` raises `ValueError` instead.  For
`group([(fn, *args), ...])` it is **required**, because the fallback would be
the generated `group-{n}` id, which changes every run and would never match —
`ValueError` at submit time rather than a checkpoint that appears to work and
never resumes.

---

## 13. Cross-cutting reference

### The flag glossary

| Flag | Meaning | Set by | Cleared by |
|---|---|---|---|
| `_accepting` | `submit` allowed | ctor / `reset` | `shutdown`, sync-`cancel` path |
| `_halt` | workers skip cancellable queued tasks; retries suppressed | `_abort` (timeout, fail_first, force), graceful shutdown post-drain | `start()`, end of `run()` |
| `_closed` | terminal; `start` raises `ClosedError` | `shutdown` | `reset` |
| `_started` | workers exist / may be spawned | `start` | `_stop_workers` |
| `_running` | a `run()` is in flight | `run` entry | `run` finally |
| `_timed_out` | this run hit its deadline | run timeout path | run finally (after the summary snapshots it) |

### The `must_complete` decision matrix

| Event | Ordinary task | `must_complete` task |
|---|---|---|
| graceful `shutdown()` / context exit | runs to completion | runs to completion |
| run timeout, `on_timeout="complete"` | cancelled | runs to completion (idle wait covers it) |
| run timeout, `on_timeout="cancel"` | cancelled | cancelled |
| `fail_policy="fail_first"` trip | cancelled | spared (`kill=False`) |
| `handle.cancel()` / `group.cancel()` | cancelled | cancelled (explicit always wins) |
| `shutdown(force=True)` / `queue.cancel()` | cancelled | cancelled |

Mechanically this is one parameter: every abort path is
`kill: bool` — `kill=False` skips `must_complete` tasks, `kill=True`
doesn't.

### Cancellation, per backend

| | Queued/scheduled | Running |
|---|---|---|
| `AsyncQueue` | withdraw from `_waiting` (disarm timer if any) → record; the ready entry goes stale | `runner.cancel()`; the runner's `CancelledError` handler (or the worker's `finally`) records |
| `ThreadQueue` | withdraw from `_waiting`/`_timed` → record; heap and ready entries go stale | `ctl.interrupt()`: cancel event + wake event; supervisor raises `_Cancelled`; the execution thread is **abandoned** and replaced |
| `ProcessQueue` | same as thread | `ctl.interrupt()` additionally `slot.terminate()` (marking it stale); the pipe/sentinel wakes the coordinator; process is reaped and respawned |

### Timing conventions

All engine timing is `time.perf_counter()` (monotonic): `created_at`,
`started_at`, `finished_at`, `scheduled_for`, deadlines, and the rate gate.
The only wall-clock input is `TaskOptions.run_at`, converted once at submit
by `_schedule_target`.

### Naming conventions

Threads/tasks are named for debuggability: `osiiso-worker-<n>` (workers),
`osiiso-task-<id8>` (async runners), `osiiso-exec-<n>` (a thread worker's execution thread),
`osiiso-timer` (sync scheduler), `osiiso-pool-worker` (subprocesses).
Seeing these in a stack dump tells you exactly which layer you are in.

---

## 14. Tests, tooling, and how to work on this

### Layout

| File | Covers |
|---|---|
| `tests/test_async_queue.py` | AsyncQueue end-to-end: submit/map/group, retries, policies, timeouts, drain-on-exit regression, bounded queue, rate limiting, scheduling non-blocking, priorities, callbacks, metadata, `amap` |
| `tests/test_thread_queue.py` | same matrix for ThreadQueue + blocking bounded submit, initializer (including thread-local state reaching tasks), execution-thread reuse, `iter_completed`, `tmap` |
| `tests/test_process_queue.py` | same + pool reuse (PID equality), crash recovery, child initializer, unpicklable results, `pmap`.  All task functions are module-level (spawn pickling) |
| `tests/test_handle.py` / `test_group.py` | handle/group units driven by hand-built handles and `_mark_finished`, including cross-thread and cross-loop resolution |
| `tests/test_shared_queue.py` / `test_checkpoint.py` | cross-thread submission; resumable fan-out across all three backends |
| `tests/test_examples.py` | runs `examples/feature_gallery.py` and the Hacker News showcase (twice, to prove it resumes) in fresh interpreters |
| `tests/test_options.py` / `test_result.py` / `test_exceptions.py` / `test_loop.py` | the leaf modules |

pytest runs with `asyncio_mode = "auto"` (async tests need no decorator) and
a 120 s per-test timeout (`pytest-timeout`), so a deadlock regression cannot
hang the run: on Linux and macOS the hung test fails, and on Windows (where
the plugin uses its thread method) the run ends at the first timeout with
every thread's stack dumped.  `TestReviewFindings` in several files holds
the regression tests for the findings in `docs/review-guide.md` §8.

### Project layout & packaging

- **src layout**: the package lives in `src/osiiso/`; setuptools is pointed
  at it via `package-dir "" = "src"` in `pyproject.toml`.  You must install
  the package (`uv sync` does an editable install) — you cannot import it
  from a bare checkout.
- **Zero runtime dependencies**, `requires-python >= 3.13`.  The code uses
  PEP 695 generics (`def run[T](...)` in `loop.py`), `X | None` unions, and
  `slots=True` dataclasses throughout — do not "fix" these for older
  Pythons.
- **`py.typed`** ships in the package, so the inline annotations are the
  type stubs; keep signatures accurate.
- **Optional extras**: `osiiso[uvloop]` (picked up automatically by
  `osiiso.run`), plus `docs` and `dev` extras for contributors.
- **Lint/format**: ruff with `line-length = 140` and rules `B, E, F, I, UP`;
  the formatter runs with `skip-magic-trailing-comma`.  Run both before
  committing (commands below).
- **Docs**: mkdocs-material; this page is registered in `mkdocs.yml` under
  **Internals → Codebase Walkthrough**.

### Commands

```bash
uv sync --extra dev --extra docs                 # sync is exact: name every extra you need
.venv/Scripts/python -m pytest tests/ -q
.venv/Scripts/python -m ruff check . && .venv/Scripts/python -m ruff format --check .
uv run mypy
uv run --extra docs mkdocs build --strict        # docs site
python examples/feature_gallery.py               # quick end-to-end smoke
```

### Recipes for common changes

**Add a new `TaskOptions` field** — add the field + validation in
`options.py` (`OPTION_FIELDS` updates itself); thread it through
`_SubmitPlane._new_task` → the handle slots/ctor in `handle.py` →
`make_result` and the `TaskResult` field in `result.py`; consume it in the
engine(s); add tests in `test_options.py` plus one behavioural test per
affected queue.  (The `metadata` field is a complete worked example in the
git history.)

**Add a queue constructor parameter** — add it to the three public
signatures (`AsyncQueue.__init__`, `_SyncQueue.__init__` — which
`ThreadQueue` inherits — and `ProcessQueue.__init__`); if it is shared,
store and validate it in `_QueueBase.__init__`; document it in the class
docstrings and `docs/reference/*.md`.

**Add a fourth backend** — subclass `_SyncQueue`, implement `_validate_fn`,
`_execute(t, ctl, wctx)` honouring its contract (return value; raise
`_Cancelled` / `TimeoutError` / the task's error) and `_worker_ctx(wid)`
(return `None` if you need no per-worker state), and optionally
`_close_worker_ctx` for per-worker resources and `_auto_scale` for the
auto-scaling ceiling.  You inherit submission,
scheduling, retries, rate limiting, policies, and lifecycle for free —
`ThreadQueue` and `ProcessQueue` are the two references.

**Touching completion or cancellation?** Re-read the two invariants in §1
first.  Every new terminal path must funnel through `_record`; every waiting
task must be registered in `_waiting`; and anything that pops tasks from a
physical container must skip ones no longer in `_waiting`.
