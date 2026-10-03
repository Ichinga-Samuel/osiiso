# Hacker News Showcase

This is a complete, runnable example project. It keeps the Hacker News data
shape but defaults to local fixtures, so it can be used in docs, CI, and
workshops without depending on the network.

Run it from the repository root:

```bash
uv run python -m examples.hackernews_showcase --limit 6
```

Item and user fetches are checkpointed, so a second run restores them instead of
fetching them again:

```bash
uv run python -m examples.hackernews_showcase --limit 6    # items restored: 0/6 (fetched 6)
uv run python -m examples.hackernews_showcase --limit 6    # items restored: 6/6 (fetched 0)
uv run python -m examples.hackernews_showcase --reset-checkpoint
uv run python -m examples.hackernews_showcase --no-checkpoint
```

Use the live Hacker News API (rate-limited to 20 requests per second):

```bash
uv run python -m examples.hackernews_showcase --limit 20 --online
```

`python -m examples.run_example` runs the same pipeline against the live API for
100 items, writing its database and checkpoint to the current directory.

The project uses all three queue backends:

- `AsyncQueue` fetches feeds, items, and users with priorities, retries with
  backoff, timeouts, a rate limit for the live API, groups, hooks, and
  `TaskOptions`. One queue serves all three fetch rounds, and items and users
  resume from a `Checkpoint`.
- `ThreadQueue` persists fetched records into SQLite with `must_complete`
  writes, a delayed metric, groups, and strict summaries.
- `ProcessQueue` ranks items and builds aggregate analytics in subprocesses,
  reading every result off its group so values stay in input order.

The modules are intentionally small:

- `api.py` is the async Hacker News client.
- `fixtures.py` provides deterministic offline data.
- `models.py` normalizes item and user records.
- `store.py` writes to SQLite safely from worker threads.
- `analytics.py` contains top-level process-safe CPU functions.
- `workflows.py` composes the queues into a pipeline.
