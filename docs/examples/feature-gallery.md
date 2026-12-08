# Feature Gallery

`examples/feature_gallery.py` is a guided tour of osiiso in one runnable script:
every queue, the main task options and policies, the shortcuts, and resumable
fan-out. It finishes in a few seconds, most of them spent starting
`ProcessQueue` subprocesses.

---

## Run It

```bash
uv run python examples/feature_gallery.py
```

Or, with osiiso installed:

```bash
python examples/feature_gallery.py
```

---

## What It Covers

### AsyncQueue

- `submit()` with `priority`, `must_complete`, and custom names
- `map()` with a shared `TaskOptions`, and a heterogeneous `group()`
- The `@q.task()` decorator with retries and a timeout
- Lifecycle hooks: `on_start`, `on_complete`, `on_retry`
- `detached` tasks with `metadata`: they run, but stay out of the summary
- `RunSummary.display()`, `by_group()`, and `by_task_id()`
- Running one queue several times; each summary covers the work finished since the previous run
- `as_completed()` for results in completion order, with typed `TaskHandle`s

### Policies and backpressure

- `fail_policy="fail_first"`: the first failure cancels the rest, while
  `must_complete` work is spared
- A run timeout with `on_timeout="complete"`
- A bounded queue (`size=`) refusing a whole batch that does not fit
- Rate limiting with `rate=` and `burst=`

### SharedQueue

- Producers on plain threads submitting into a queue served by one event loop
- Keeping the loop free while producers submit (the one way to deadlock it)
- Awaiting `TaskHandle`s directly

### ThreadQueue

- An `initializer` whose thread-local state reaches every task
- Retries with a delay, a heterogeneous group, and `group.values()`
- Scheduling with `run_at=`
- `iter_completed()` for blocking completion-order iteration

### ProcessQueue

- `group()` over CPU-bound work in subprocesses
- A per-task `timeout` stopping a tight loop that no thread could interrupt,
  while the pool keeps serving

### Shortcuts

- `amap()`, `tmap()`, and `pmap()`: one callable over many inputs, with values
  returned in input order

### Checkpoint

- `checkpoint=` on `group()` for resumable fan-out
- Only successes are recorded, so failures run again on the next pass
- `count()` to see how much has been recorded
- `RunSummary.total_submitted` showing how little was re-run

---

## Source Code

```python
--8<-- "examples/feature_gallery.py"
```

---

## Output

Durations and the rate-limit spread vary slightly from run to run; everything
else is deterministic.

```text
AsyncQueue
----------------------------------------
  Run Summary: PASSED
----------------------------------------
  Total tasks : 6
  Succeeded   : 6
  Failed      : 0
  Cancelled   : 0
  Duration    : 0.079s
----------------------------------------
By group    : {'-': 2, 'mapped': 2, 'mixed': 2}
Detached    : async:audit {'tenant': 'acme'} | in summary: False
Hooks       : {'start': 7, 'retry': 0, 'complete': 7}
as_completed: ['async:fast', 'async:mid', 'async:slow']

Policies and backpressure
fail_first  : 1 failed, 3 cancelled | must_complete -> async:audit
run timeout : timed out | slow -> cancelled | flush -> succeeded
bounded     : queue is full: this batch needs more than the 3 free slot(s); nothing was submitted
admitted    : 0
rate=10/s   : 4 starts over 0.2s (2 at once, then one every 0.1s)

SharedQueue
From threads: ['async:alpha-0', 'async:alpha-1', 'async:beta-0', 'async:beta-1']

ThreadQueue
Retried     : retry-ok after 2 attempts
Thread-local: ['client(db://demo):a', 'client(db://demo):b']
Group values: ('thread:grouped', 15)
Scheduled   : thread:scheduled
Completion  : ['thread:fast', 'thread:mid', 'thread:slow']

ProcessQueue
Squares     : (4, 9, 16)
Mixed       : (42, 81)
Runaway     : TimeoutError | pool still serving: 121

Shortcuts: one callable over many inputs, values back in input order
amap        : ('async:x', 'async:y')
tmap        : ('thread:x', 'thread:y')
pmap        : (0, 1, 4, 9, 16)

Checkpoint (resumable fan-out)
First pass  : ['double=succeeded', 'double=succeeded', 'double=failed', 'double=succeeded', 'double=succeeded', 'double=failed']
Recorded    : 4 of 6
Second pass : (2, 4, 6, 8, 10, 12)
Re-ran 2 of 6; the rest were restored from the checkpoint
```

The detached task is the seventh start and completion counted by the hooks,
although the summary reports six tasks.

---

## Use This Script To

- **Verify an installation**: a quick end-to-end check that the package works
- **Explore the API**: every major feature in one place
- **Copy patterns**: each section is a self-contained starting point
