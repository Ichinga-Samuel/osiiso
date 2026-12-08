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

## Output files

A run writes two SQLite files. By default both go to the system temporary
directory (`tempfile.gettempdir()`), so running the showcase from the repository
root leaves the repository untouched:

| File | Contents | Change it with |
|------|----------|----------------|
| `osiiso_hn_showcase.sqlite3` | The fetched items and users, plus one metric | `--database PATH` |
| `osiiso_hn_checkpoint.sqlite3` | Which items and users have been fetched | `--checkpoint PATH`, or `--no-checkpoint` to write none |

The report printed at the end shows both paths, and directories that do not exist
yet are created. The files stay there between runs, which is what lets the second
run resume; `--reset-checkpoint` forgets the past fetches. Fixture runs and
`--online` runs share these defaults, so give live runs their own paths to keep
the two apart.

`python -m examples.run_example` runs the same pipeline against the live API for
100 items. It writes `hacker_news.sqlite3` and `hacker_news_checkpoint.sqlite3`
to the current directory; the repository ignores `*.sqlite3` files.

## How it works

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
