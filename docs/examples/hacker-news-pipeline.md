# Hacker News Pipeline

The `examples/hackernews_showcase` project demonstrates a complete multi-backend
pipeline using all three osiiso backends. It fetches Hacker News data,
persists it to SQLite, and runs CPU-bound analytics.

Every code excerpt on this page is included straight from the example's source,
so it always matches what runs.

---

## Run It

### Offline (Fixtures)

```bash
uv run python -m examples.hackernews_showcase --limit 6
```

### Online (Live API)

```bash
uv run python -m examples.hackernews_showcase --limit 20 --online
```

Live requests are rate-limited to 20 per second, because the API is public and
shared. `python -m examples.run_example` runs the same pipeline live for 100
items, writing its database and checkpoint to the current directory.

### Resuming

Item and user fetches are checkpointed, so a second run fetches nothing:

```bash
uv run python -m examples.hackernews_showcase --limit 6    # items restored: 0/6 (fetched 6)
uv run python -m examples.hackernews_showcase --limit 6    # items restored: 6/6 (fetched 0)
uv run python -m examples.hackernews_showcase --reset-checkpoint
uv run python -m examples.hackernews_showcase --no-checkpoint
```

By default the showcase keeps its database and its checkpoint in the system
temporary directory; `--database` and `--checkpoint` name other paths.

---

## Pipeline Architecture

```mermaid
graph LR
    A["AsyncQueue<br/>Fetch feeds, items, users"] --> B["ThreadQueue<br/>Write to SQLite"]
    B --> C["ProcessQueue<br/>Score, rank, keywords"]

    style A fill:#6366f1,color:#fff,stroke:none
    style B fill:#8b5cf6,color:#fff,stroke:none
    style C fill:#a855f7,color:#fff,stroke:none
```

### Stage 1: Async Fetch

A single `AsyncQueue` fetches feeds, items, and user profiles from the Hacker
News API (or local fixtures) in three rounds. The queue is rate-limited only when
it talks to the live API:

```python
--8<-- "examples/hackernews_showcase/workflows.py:queue"
```

The feeds come first, and are deliberately not checkpointed:

```python
--8<-- "examples/hackernews_showcase/workflows.py:feeds"
```

Items and users are fetched through a [`Checkpoint`](../reference/checkpoint.md),
so a re-run only requests what is missing:

```python
--8<-- "examples/hackernews_showcase/workflows.py:items"
```

The user round uses the heterogeneous `group([(fn, *args), ...])` form, which
needs an explicit namespace (or group id):

```python
--8<-- "examples/hackernews_showcase/workflows.py:users"
```

**Features demonstrated:** priorities, retries with backoff, per-task timeouts,
a run timeout, a rate limit, groups, typed hooks, one queue serving several
runs, and resumable fetches.

!!! warning "Read values off the group, not the summary"
    Restored tasks never enter the queue, so they are absent from the
    [`RunSummary`](../reference/runsummary.md) but present on their handles.
    With a checkpoint in play, take values from `group.values()`: reading
    `summary.values` would silently drop everything that was restored.

### Stage 2: Thread Persistence

`ThreadQueue` writes items, users, and a metric to a SQLite database:

```python
--8<-- "examples/hackernews_showcase/workflows.py:persist"
```

**Features demonstrated:** blocking sync work, `must_complete` protection, a
delayed task, groups, and strict summaries.

### Stage 3: Process Analytics

`ProcessQueue` runs the CPU-bound analysis across subprocesses:

```python
--8<-- "examples/hackernews_showcase/workflows.py:analyze"
```

**Features demonstrated:** process-safe top-level functions, tuple-wrapped dict
arguments, and results read from groups in input order.

!!! tip "Dict arguments in `map()` and `group()`"
    Both treat a dictionary element as keyword arguments. When the dict itself
    should be the positional argument, wrap it in a tuple: `(item,)`.

!!! note "Why the rankings come from a group"
    `summary.values` lists results in *completion* order and mixes every task
    of the run together. Giving the rankings their own group keeps them apart
    from the other analytics and in input order.

---

## Project Files

| File | Description |
|------|-------------|
| `api.py` | Async Hacker News client (HTTP or fixtures) |
| `fixtures.py` | Offline test data for repeatable runs |
| `models.py` | Record normalization and data types |
| `store.py` | Thread-safe SQLite writer |
| `analytics.py` | Process-safe CPU functions (top-level) |
| `workflows.py` | Queue orchestration across all three stages |
| `__main__.py` | CLI entry point with `--limit`, `--online`, and checkpoint flags |
| `../run_example.py` | The live pipeline for 100 items, resumable |

---

## Key Patterns

### Resumable Fetches

The checkpoint is opened around the whole pipeline, so it outlives every queue
and closes only once all completion callbacks have fired:

```python
--8<-- "examples/hackernews_showcase/__main__.py:checkpoint"
```

Counting restored records uses the `attempts == 0` marker: a restored result
never executed during this run.

```python
--8<-- "examples/hackernews_showcase/workflows.py:restored"
```

### One Queue, Several Runs

The async stage submits three rounds to the same queue and calls `run()` after
each. Nothing needs resetting in between: every `run()` returns a summary of the
work finished since the previous `run()` returned. Reach for `reset()` only to
reuse a queue after `shutdown()`; a queue can even be driven by successive event
loops without it.

### Protected Writes

Critical database writes use `must_complete=True`, so a run timeout or a
`fail_first` abort cannot cancel them halfway (see the persistence excerpt).

### Typed Hooks for Observability

Hooks receive typed objects: `on_complete` gets a `TaskResult`, and `on_retry`
gets the `TaskHandle` plus the exception.

```python
--8<-- "examples/hackernews_showcase/workflows.py:hooks"
```
