"""Run the Hacker News pipeline against the live API, resumably.

    python -m examples.run_example

Fetches 100 items (at most ``LIVE_RATE`` requests per second), stores them in
``hacker_news.sqlite3``, and records every completed fetch in
``hacker_news_checkpoint.sqlite3``. Kill it halfway and run it again: only the
missing items and users are fetched.

Both files are created in the current directory, which is the repository root when
the command above is run from there (the repository ignores ``*.sqlite3`` and the
``-wal`` / ``-shm`` files SQLite keeps beside an open checkpoint). Delete them to
start over.

For the offline, fixture-backed version use ``python -m examples.hackernews_showcase``,
which writes to the system temporary directory instead.
"""

import osiiso
from osiiso import Checkpoint

from .hackernews_showcase import print_report, run_pipeline

#: Output files, relative to the current directory.
DATABASE = "hacker_news.sqlite3"
CHECKPOINT = "hacker_news_checkpoint.sqlite3"


async def run_example() -> None:
    # Open the checkpoint around the whole pipeline, so it closes only after every
    # completion callback has recorded its result.
    with Checkpoint(CHECKPOINT) as cp:
        result = await run_pipeline(100, database=DATABASE, offline=False, checkpoint=cp)
        print_report(result)


if __name__ == "__main__":
    osiiso.run(run_example())
