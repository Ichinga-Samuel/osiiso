"""Run the Hacker News pipeline against the live API, resumably.

    python -m examples.run_example

Fetches 100 items (at most ``LIVE_RATE`` requests per second), stores them in
``hacker_news.sqlite3``, and records every completed fetch in
``hacker_news_checkpoint.sqlite3``, both in the current directory. Kill it halfway
and run it again: only the missing items and users are fetched.

For the offline, fixture-backed version use ``python -m examples.hackernews_showcase``.
"""

import osiiso
from osiiso import Checkpoint

from .hackernews_showcase import print_report, run_pipeline


async def run_example() -> None:
    # Open the checkpoint around the whole pipeline, so it closes only after every
    # completion callback has recorded its result.
    with Checkpoint("hacker_news_checkpoint.sqlite3") as cp:
        result = await run_pipeline(100, database="hacker_news.sqlite3", offline=False, checkpoint=cp)
        print_report(result)


if __name__ == "__main__":
    osiiso.run(run_example())
