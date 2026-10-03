"""The runnable examples must keep working against the current library.

Each example runs in a fresh interpreter, exactly as a user would run it, so the
spawn start method, ``__main__`` guards, and package imports are exercised for real.
Only deterministic output is asserted; ordering that depends on timing is not.
"""

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def run_example(*args: str) -> str:
    env = dict(os.environ, PYTHONIOENCODING="utf-8")
    proc = subprocess.run([sys.executable, *args], cwd=ROOT, env=env, capture_output=True, text=True, encoding="utf-8", timeout=110)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    return proc.stdout


def test_feature_gallery_runs():
    out = run_example("examples/feature_gallery.py")
    for line in (
        "Detached    : async:audit {'tenant': 'acme'} | in summary: False",
        "fail_first  : 1 failed, 3 cancelled | must_complete -> async:audit",
        "run timeout : timed out | slow -> cancelled | flush -> succeeded",
        "admitted    : 0",
        "From threads: ['async:alpha-0', 'async:alpha-1', 'async:beta-0', 'async:beta-1']",
        "Thread-local: ['client(db://demo):a', 'client(db://demo):b']",
        "Runaway     : TimeoutError | pool still serving: 121",
        "pmap        : (0, 1, 4, 9, 16)",
        "Re-ran 2 of 6; the rest were restored from the checkpoint",
    ):
        assert line in out


def test_hackernews_showcase_resumes_from_its_checkpoint(tmp_path):
    args = ("-m", "examples.hackernews_showcase", "--database", str(tmp_path / "hn.sqlite3"), "--checkpoint", str(tmp_path / "cp.sqlite3"))
    first = run_example(*args)
    second = run_example(*args)
    assert "items restored: 0/6 (fetched 6)" in first
    assert "items restored: 6/6 (fetched 0)" in second
    assert "users restored: 5/5 (fetched 0)" in second
    assert "SQLite counts: {'items': 6, 'users': 5, 'metrics': 1}" in second
    assert "1001: 9.402 - SQLite queues for small teams" in second
