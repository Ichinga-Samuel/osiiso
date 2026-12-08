"""The runnable examples must keep working against the current library.

Each example runs in a fresh interpreter, the way a user would run it, so the spawn start
method, ``__main__`` guards, and package imports are exercised for real. The interpreter is
started in the test's ``tmp_path`` with the repository on ``PYTHONPATH``, so whatever an
example writes lands there and never in the repository. Only deterministic output is
asserted; ordering that depends on timing is not.
"""

import contextlib
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"

if not (EXAMPLES / "__init__.py").is_file():
    pytest.skip("the examples package is not part of this copy of the project", allow_module_level=True)

# Seconds one example may run before it is killed and its test fails. A run takes a few seconds,
# most of them spent starting subprocesses; the rest is room for a heavily loaded machine.
RUN_TIMEOUT = 120.0

# A test here starts an example at most twice, and its own limit sits above that. A hung example
# then fails its test, with its output, instead of tripping the suite-wide limit ("timeout" in
# pyproject.toml), which on Windows ends the whole test run.
pytestmark = pytest.mark.timeout(2 * RUN_TIMEOUT + 60)


def _kill_tree(proc: subprocess.Popen[str]) -> None:
    """Kill an example together with the pool subprocesses it started.

    Killing the interpreter alone would orphan them, and one caught in a tight loop would
    keep the output pipes open, so collecting the output would wait for it forever.
    """
    with contextlib.suppress(OSError):
        if sys.platform == "win32":
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True, check=False)
        else:
            os.killpg(proc.pid, signal.SIGKILL)  # The example leads its own session: see run_example().
    proc.kill()


def run_example(*args: str, cwd: Path, timeout: float) -> str:
    """Run ``python *args`` from *cwd* and return its stdout; fail the test with all it printed if it errors or overruns."""
    # Entries the test run itself was given stay valid although the example starts somewhere else.
    inherited = [os.path.abspath(entry) for entry in os.environ.get("PYTHONPATH", "").split(os.pathsep) if entry]
    env = dict(
        os.environ,
        PYTHONPATH=os.pathsep.join([str(ROOT), *inherited]),
        PYTHONDONTWRITEBYTECODE="1",  # Not even a __pycache__ is left beside the examples.
        PYTHONIOENCODING="utf-8",
    )
    proc = subprocess.Popen(
        [sys.executable, *args],
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        start_new_session=sys.platform != "win32",  # Its own process group, which _kill_tree() can signal as a whole.
    )
    try:
        out, err = proc.communicate(timeout=timeout)
    except BaseException as stopped:
        # It overran, or the test itself was interrupted: either way nothing is left running behind it.
        _kill_tree(proc)
        out, err = proc.communicate()
        if not isinstance(stopped, subprocess.TimeoutExpired):
            raise
        pytest.fail(f"python {' '.join(args)} was still running after {timeout:g}s\n{out}{err}")
    assert proc.returncode == 0, out + err
    return out


def test_feature_gallery_runs(tmp_path):
    out = run_example(str(EXAMPLES / "feature_gallery.py"), cwd=tmp_path, timeout=RUN_TIMEOUT)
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
    assert list(tmp_path.iterdir()) == [], "the gallery is documented to write no files"


def test_hackernews_showcase_help_says_where_files_go(tmp_path):
    out = run_example("-m", "examples.hackernews_showcase", "--help", cwd=tmp_path, timeout=RUN_TIMEOUT)
    text = " ".join(out.split())  # argparse wraps its help to the terminal width
    assert "osiiso_hn_showcase.sqlite3 in the system temporary directory" in text
    assert "osiiso_hn_checkpoint.sqlite3 in the system temporary directory" in text
    assert list(tmp_path.iterdir()) == []


def test_hackernews_showcase_resumes_from_its_checkpoint(tmp_path):
    # Neither directory exists yet: the showcase creates what its output paths need.
    database, checkpoint = tmp_path / "data" / "hn.sqlite3", tmp_path / "state" / "cp.sqlite3"
    args = ("-m", "examples.hackernews_showcase", "--limit", "6", "--database", str(database), "--checkpoint", str(checkpoint))
    first = run_example(*args, cwd=tmp_path, timeout=RUN_TIMEOUT)
    second = run_example(*args, cwd=tmp_path, timeout=RUN_TIMEOUT)
    assert "items restored: 0/6 (fetched 6)" in first
    assert "items restored: 6/6 (fetched 0)" in second
    assert "users restored: 5/5 (fetched 0)" in second
    assert "SQLite counts: {'items': 6, 'users': 5, 'metrics': 1}" in second
    assert "1001: 9.402 - SQLite queues for small teams" in second
    assert database.is_file() and checkpoint.is_file()
    assert sorted(path.name for path in tmp_path.iterdir()) == ["data", "state"], "explicit paths must be the only output"
