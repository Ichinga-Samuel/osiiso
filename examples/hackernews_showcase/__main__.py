"""Run the Hacker News showcase.

Usage:
    python -m examples.hackernews_showcase --limit 6

Item and user fetches are checkpointed, so running it twice fetches nothing
the second time:

    python -m examples.hackernews_showcase --limit 6      # fetches everything
    python -m examples.hackernews_showcase --limit 6      # restores everything
    python -m examples.hackernews_showcase --reset-checkpoint

A run writes two SQLite files, by default into the system temporary directory
(``tempfile.gettempdir()``): the fetched records go to ``osiiso_hn_showcase.sqlite3``
and the checkpoint to ``osiiso_hn_checkpoint.sqlite3``. ``--database`` and
``--checkpoint`` name other paths, ``--no-checkpoint`` leaves the second file out,
and the report printed at the end shows where both went.
"""

from __future__ import annotations

import argparse
import logging
import tempfile
from pathlib import Path

import osiiso
from osiiso import Checkpoint

from .workflows import LIVE_RATE, print_report, run_pipeline

#: Default output file names. The files go to the system temporary directory: a run started from
#: the repository writes nothing into it, and they persist there, which is what lets a second
#: run resume from the first.
DEFAULT_DATABASE = "osiiso_hn_showcase.sqlite3"
DEFAULT_CHECKPOINT = "osiiso_hn_checkpoint.sqlite3"


def parse_args() -> argparse.Namespace:
    tmp = Path(tempfile.gettempdir())
    parser = argparse.ArgumentParser(prog="python -m examples.hackernews_showcase", description="Run the osiiso Hacker News showcase.")
    parser.add_argument("--limit", type=int, default=6, help="Number of story/job/poll items to fetch.")
    parser.add_argument(
        "--database",
        type=Path,
        default=tmp / DEFAULT_DATABASE,
        help=f"SQLite file for the fetched records (default: {DEFAULT_DATABASE} in the system temporary directory).",
    )
    parser.add_argument(
        "--checkpoint",
        type=Path,
        default=tmp / DEFAULT_CHECKPOINT,
        help=f"SQLite file recording what has been fetched (default: {DEFAULT_CHECKPOINT} in the system temporary directory).",
    )
    parser.add_argument("--no-checkpoint", action="store_true", help="Fetch everything every run.")
    parser.add_argument("--reset-checkpoint", action="store_true", help="Forget past fetches, then run.")
    parser.add_argument(
        "--online", action="store_true", help=f"Use the live Hacker News API (at most {LIVE_RATE:g} requests/s) instead of fixtures."
    )
    parser.add_argument("--debug", action="store_true", help="Enable debug logging.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    logging.basicConfig(level=logging.DEBUG if args.debug else logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    if args.no_checkpoint:
        result = osiiso.run(run_pipeline(args.limit, database=args.database, offline=not args.online))
        print_report(result)
        return

    # The store creates the directory of --database; a checkpoint expects its own to exist.
    args.checkpoint.parent.mkdir(parents=True, exist_ok=True)

    # --8<-- [start:checkpoint]
    # Opened around the pipeline so every completion callback has fired before it closes.
    with Checkpoint(args.checkpoint) as cp:
        if args.reset_checkpoint:
            print(f"Cleared {cp.clear()} checkpoint record(s).")
        result = osiiso.run(run_pipeline(args.limit, database=args.database, offline=not args.online, checkpoint=cp))
        print_report(result)
    # --8<-- [end:checkpoint]


if __name__ == "__main__":
    main()
