"""End-to-end workflows that exercise all three osiiso queues.

Lines marked ``--8<--`` delimit the excerpts that ``docs/examples/hacker-news-pipeline.md``
includes, so the documentation always shows the code exactly as it is.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from osiiso import AsyncQueue, Checkpoint, ProcessQueue, TaskGroup, TaskHandle, TaskOptions, TaskResult, ThreadQueue

from .analytics import keyword_counts, rank_item, summarize_scores
from .api import HNClient
from .store import SQLiteStore

logger = logging.getLogger(__name__)

#: Requests per second allowed against the live API, which is public and shared. Fixtures need no cap.
LIVE_RATE = 20.0


def _complete_label(result: TaskResult) -> str:
    return f"{result.name}:{result.status}"


# --8<-- [start:restored]
def _restored(group: TaskGroup) -> int:
    """How many of a group's results came from the checkpoint instead of the network.

    A restored result never executed during this run, so its ``attempts`` is 0.
    """
    return sum(1 for handle in group if handle.done() and handle.result().attempts == 0)


# --8<-- [end:restored]


async def fetch_hacker_news(limit: int, *, offline: bool = True, checkpoint: Checkpoint | None = None) -> dict[str, Any]:
    """Fetch feeds, items, and users with AsyncQueue.

    Args:
        limit: How many item ids to pull off the feeds.
        offline: Serve from fixtures instead of the live API.
        checkpoint: When given, items and users already fetched in an earlier
            run are restored from it instead of being requested again.
    """

    client = HNClient(offline=offline)
    events: list[str] = []

    # --8<-- [start:hooks]
    def on_complete(result: TaskResult) -> None:
        events.append(_complete_label(result))

    def on_retry(handle: TaskHandle, exc: BaseException) -> None:
        logger.warning("retrying %s after %s", handle.name, exc)

    # --8<-- [end:hooks]

    feed_opts = TaskOptions(priority=0, timeout=5, retries=2, retry_delay=0.05, backoff=2, name="fetch-feed")
    item_opts = feed_opts.replace(priority=1, group_id="items", name="fetch-item")
    user_opts = feed_opts.replace(priority=2, group_id="users", name="fetch-user")

    # --8<-- [start:queue]
    # One queue serves all three rounds below; each run() summarizes the work finished since the previous one.
    rate = None if offline else LIVE_RATE
    async with AsyncQueue(workers=8, rate=rate, burst=8, timeout=60, on_complete=on_complete, on_retry=on_retry) as q:
        # --8<-- [end:queue]
        # --8<-- [start:feeds]
        # Feeds are deliberately *not* checkpointed: "top stories" changes by the minute,
        # so restoring a stale index would defeat the point of re-running.
        feed_group = q.group([(client.feed, name) for name in ["top", "new", "best"]], group_id="feeds", opts=feed_opts)
        await q.run(strict=True)
        feed_values = await feed_group.values()
        # --8<-- [end:feeds]

        item_ids = list(dict.fromkeys(item_id for feed in feed_values for item_id in feed))[:limit]

        # --8<-- [start:items]
        # Items are stable once fetched, so they are checkpointed and a re-run only requests
        # what is missing. Item ids are plain ints, so the default key (their JSON) is fine.
        item_group = q.group(client.item, item_ids, opts=item_opts, checkpoint=checkpoint, namespace="hn-item")
        await q.run(strict=True)
        # Read values off the *group*: restored tasks never enter the queue, so they are
        # missing from the run summary but present on their handles.
        items = [dict(item) for item in await item_group.values()]
        # --8<-- [end:items]

        # --8<-- [start:users]
        # Each entry of the heterogeneous form carries a live callable, so the fan-out needs
        # an explicit namespace; key= keys each entry on its user id alone.
        user_ids = sorted({str(item["by"]) for item in items if item.get("by")})
        user_group = q.group(
            [(client.user, user_id) for user_id in user_ids],
            opts=user_opts,
            checkpoint=checkpoint,
            namespace="hn-user",
            key=lambda entry: entry[1],
        )
        await q.run(strict=True)
        users = [dict(user) for user in await user_group.values()]
        # --8<-- [end:users]

    return {
        "item_ids": item_ids,
        "items": items,
        "users": users,
        "events": events,
        "restored_items": _restored(item_group),
        "restored_users": _restored(user_group),
    }


def persist_hacker_news(database: str | Path, items: list[dict[str, Any]], users: list[dict[str, Any]]) -> dict[str, Any]:
    """Persist records with ThreadQueue."""

    store = SQLiteStore(database)
    store.create_schema()

    completed: list[str] = []

    def on_complete(result: TaskResult) -> None:
        completed.append(_complete_label(result))

    save_item = TaskOptions(priority=0, must_complete=True, timeout=3, retries=1, name="save-item")
    save_user = save_item.replace(priority=1, name="save-user")

    try:
        # --8<-- [start:persist]
        with ThreadQueue(workers=4, on_complete=on_complete) as q:
            item_group = q.group([(store.save_item, item) for item in items], group_id="items", opts=save_item)
            user_group = q.group([(store.save_user, user) for user in users], group_id="users", opts=save_user)
            # must_complete writes survive a run timeout or a fail_first abort; delay= schedules this one.
            q.submit(store.save_metric, "last_batch_items", len(items), must_complete=True, priority=0, delay=0.01, name="save-metric")
            summary = q.run(strict=True)
        # --8<-- [end:persist]

        return {
            "summary": summary,
            "item_values": item_group.values(),
            "user_values": user_group.values(),
            "counts": store.counts(),
            "events": completed,
        }
    finally:
        store.close()


def analyze_hacker_news(items: list[dict[str, Any]]) -> dict[str, Any]:
    """Analyze fetched records with ProcessQueue."""

    completed: list[str] = []

    def on_complete(result: TaskResult) -> None:
        completed.append(_complete_label(result))

    analytics_opts = TaskOptions(priority=0, timeout=10, retries=1, name="analytics")
    ranking_opts = TaskOptions(priority=1, timeout=10, retries=1, group_id="rankings", name="rank-item")

    # --8<-- [start:analyze]
    with ProcessQueue(workers=2, on_complete=on_complete) as q:
        analytics_group = q.group([(summarize_scores, items), (keyword_counts, items)], group_id="analytics", opts=analytics_opts)
        # map() and group() treat a dict element as keyword arguments, so wrap each item in a tuple.
        ranking_group = q.group(rank_item, [(item,) for item in items], opts=ranking_opts)
        summary = q.run(strict=True)

    # Values come off the groups, in input order; summary.values is in completion order.
    score_summary, keywords = analytics_group.values()
    rankings = sorted(ranking_group.values(), key=lambda row: row["hotness"], reverse=True)
    # --8<-- [end:analyze]

    return {"summary": summary, "score_summary": score_summary, "keywords": keywords, "rankings": rankings, "events": completed}


async def run_pipeline(limit: int, *, database: str | Path, offline: bool = True, checkpoint: Checkpoint | None = None) -> dict[str, Any]:
    """Fetch, persist, and analyze — optionally resuming the fetch from *checkpoint*."""
    fetched = await fetch_hacker_news(limit, offline=offline, checkpoint=checkpoint)
    persisted = persist_hacker_news(database, fetched["items"], fetched["users"])
    analytics = analyze_hacker_news(fetched["items"])
    return {
        "database": str(database),
        "checkpoint": None if checkpoint is None else checkpoint.path,
        "fetched": fetched,
        "persisted": persisted,
        "analytics": analytics,
    }


def print_report(result: dict[str, Any]) -> None:
    fetched = result["fetched"]
    persisted = result["persisted"]
    analytics = result["analytics"]

    print("Osiiso Hacker News showcase")
    print(f"Database: {result['database']}")
    print(f"Fetched items: {len(fetched['items'])}")
    print(f"Fetched users: {len(fetched['users'])}")
    if result.get("checkpoint"):
        items, users = fetched["items"], fetched["users"]
        print(f"Checkpoint: {result['checkpoint']}")
        print(f"  items restored: {fetched['restored_items']}/{len(items)} (fetched {len(items) - fetched['restored_items']})")
        print(f"  users restored: {fetched['restored_users']}/{len(users)} (fetched {len(users) - fetched['restored_users']})")
    print(f"SQLite counts: {persisted['counts']}")
    print(f"Score summary: {analytics['score_summary']}")
    print(f"Top keywords: {analytics['keywords']}")
    print("Top ranked items:")
    for row in analytics["rankings"][:5]:
        print(f"  {row['id']}: {row['hotness']} - {row['title']}")
