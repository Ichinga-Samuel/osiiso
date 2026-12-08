"""Checkpoint — completion tracking keyed by input, for resumable fan-out.

A :class:`Checkpoint` remembers which *inputs* a fan-out has already completed
successfully, so re-running the same ``map()`` / ``group()`` after a crash
skips the work that already finished:

.. code-block:: python

    from osiiso import Checkpoint, ThreadQueue

    with Checkpoint("run.sqlite") as cp:
        with ThreadQueue(workers=8) as q:
            grp = q.group(fetch, urls, checkpoint=cp, retries=2)
            q.run()
        pages = grp.values()      # still lines up 1:1 with *urls*

This is deliberately **not** a durable task queue.  The callable itself is
never persisted — only a key derived from each input, by default the value the
task returned, and which callable recorded it (its name, plus a digest of its
configuration).  Tasks that fail or are cancelled are never recorded, so they
run again on the next pass.

Storage is a single SQLite file opened in WAL mode with
``synchronous=NORMAL``: completions survive a process crash (the failure this
is built for) without paying an fsync per task.
"""

from __future__ import annotations

import json
import os
import threading
import time
from collections.abc import Callable, Iterable
from logging import getLogger
from typing import Any, NamedTuple, Self

logger = getLogger("osiiso")

# One row per completion and per callable that recorded it ("origin": its code and configuration, or "" when
# unknown), so callables configured differently keep their results side by side.  An ordinary rowid table: stored
# values can be large, and keeping them out of the primary-key index keeps lookups, counts, and misses fast.
_TABLE = """
CREATE TABLE IF NOT EXISTS {name} (
    namespace   TEXT NOT NULL,
    key         TEXT NOT NULL,
    origin      TEXT NOT NULL DEFAULT '',
    value       BLOB,
    encoding    TEXT NOT NULL,
    name        TEXT,
    recorded_at REAL NOT NULL,
    PRIMARY KEY (namespace, key, origin)
)
"""
_LAYOUT = 2  # PRAGMA user_version of a store laid out as above.

# The layouts a store may have, newest first.
_KEYED = 2  # One row per (namespace, key, origin).
_ORIGIN = 1  # One row per (namespace, key), noting its origin: a store this version could not migrate (read-only).
_PLAIN = 0  # One row per (namespace, key), origin unknown: a 1.1 store that could not be migrated.

# The origin noted for a result recorded under a namespace the caller chose (namespace=, or a group's): any
# configuration that names that namespace shares it, but a callable whose namespace was defaulted from its name does
# not take it for its own.
_EXPLICIT = "*"

# How long opening a store keeps retrying while another process holds it locked.
_OPEN_PATIENCE = 5.0

# SQLite caps host parameters per statement; batch lookups well under the limit.
_CHUNK = 500


class Hit(NamedTuple):
    """A recorded completion found in the store.

    Attributes:
        value: The value the task returned, or ``None`` when values are not retained.
        has_value: ``True`` if *value* was actually recorded, ``False`` when the
            checkpoint was created with ``store_values=False``.
    """

    value: Any
    has_value: bool


def canonical_key(entry: Any) -> str:
    """Derive a stable, human-readable key from one fan-out input.

    The input is encoded as canonical JSON (sorted keys, no whitespace), which
    keeps the key identical across runs and processes — unlike :func:`repr`,
    which embeds memory addresses for most objects and would silently never
    match on resume.

    Args:
        entry: One element of the iterable passed to ``map()`` / ``group()``.

    Returns:
        The canonical JSON encoding of *entry*.

    Raises:
        TypeError: If *entry* is not JSON-encodable; pass ``key=`` to derive a
            key yourself in that case.
    """
    try:
        return json.dumps(entry, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise TypeError(
            f"cannot derive a checkpoint key from {type(entry).__name__} — "
            f"pass key=<callable> to map()/group() to derive one yourself ({exc})"
        ) from None


def _default_encode(value: Any) -> str:
    """Encode a task's return value as compact JSON."""
    return json.dumps(value, separators=(",", ":"))


class Checkpoint:
    """A SQLite-backed record of which inputs have already completed.

    Pass one to ``map()`` / ``group()`` (or to :func:`~osiiso.amap` /
    :func:`~osiiso.tmap` / :func:`~osiiso.pmap`) via ``checkpoint=``.  Inputs
    already recorded are not submitted at all; they come back as handles that
    are already ``succeeded``, carrying the stored value, so ordering and
    ``values()`` still line up 1:1 with the input.

    Args:
        path: SQLite file to store completions in.  ``":memory:"`` gives a
            non-persistent store, which is mostly useful in tests.
        store_values: ``True`` (default) records each task's return value so it
            can be handed back on resume; the value must be encodable (JSON by
            default).  ``False`` records only the key, which is the right
            choice for tasks that exist for their side effects — restored
            handles then carry a value of ``None``.
        encoder: Callable turning a return value into ``str``/``bytes``.
            Defaults to compact JSON.
        decoder: Inverse of *encoder*.  Defaults to :func:`json.loads`.

    Note:
        Values are recorded from whichever thread or event loop resolved the
        task.  Access is serialised internally, so one :class:`Checkpoint` is
        safe to share across queues and threads in a single process.

    Example::

        cp = Checkpoint("uploads.sqlite", store_values=False)   # side-effect tasks

        with ThreadQueue(workers=4) as q:
            q.map(upload, paths, checkpoint=cp, retries=3)
            q.run()

        print(cp.count("upload"), "of", len(paths), "done")
        cp.close()
    """

    __slots__ = ("path", "store_values", "_encode", "_decode", "_db", "_lock", "_closed", "_unrecorded", "_layout", "_warned")

    def __init__(
        self,
        path: str | os.PathLike[str] = ":memory:",
        *,
        store_values: bool = True,
        encoder: Callable[[Any], str | bytes] | None = None,
        decoder: Callable[[Any], Any] | None = None,
    ) -> None:
        """Open (creating if needed) the store at *path*; see the class docstring."""
        import sqlite3  # Imported lazily so the package still imports without it.

        self.path = os.fsdecode(path)
        self.store_values = store_values
        self._encode = encoder or _default_encode
        self._decode = decoder or json.loads
        self._lock = threading.Lock()
        self._closed = False
        self._unrecorded = 0
        self._layout = _PLAIN
        self._warned: set[tuple[str, str | None, str]] = set()
        try:
            self._db = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
        except sqlite3.OperationalError as exc:
            raise sqlite3.OperationalError(f"cannot open the checkpoint file {self.path!r} ({exc}): does its directory exist?") from exc
        try:
            deadline = time.monotonic() + _OPEN_PATIENCE
            while True:
                try:
                    self._db.execute("PRAGMA journal_mode=WAL")
                    self._db.execute("PRAGMA synchronous=NORMAL")
                    self._db.execute(_TABLE.format(name="completions"))
                    self._layout = self._upgrade()
                    break
                except sqlite3.OperationalError as exc:
                    # Processes opening a file together race for the lock that switching to WAL (or upgrading) needs.
                    if "locked" not in str(exc) or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
        except BaseException:
            self._db.close()
            raise

    def _layout_of(self) -> int:
        """Which layout the table has (see ``_KEYED``)."""
        columns = {row[1]: row[5] for row in self._db.execute("PRAGMA table_info(completions)")}  # name -> position in the key
        if columns.get("origin"):
            return _KEYED
        return _ORIGIN if "origin" in columns else _PLAIN

    def _upgrade(self) -> int:
        """Bring a store written by an earlier version to the current layout, in one transaction; returns the layout.

        A store that cannot be changed (read-only media) keeps its layout and
        works as before: one row per input, so differently configured callables
        do not keep their results side by side there.
        """
        import sqlite3

        layout = self._layout_of()
        if layout == _KEYED:
            if self._db.execute("PRAGMA user_version").fetchone()[0] != _LAYOUT:
                try:
                    self._db.execute(f"PRAGMA user_version = {_LAYOUT}")
                except sqlite3.OperationalError as exc:
                    if "locked" in str(exc):
                        raise
            return layout
        try:
            self._db.execute("BEGIN IMMEDIATE")  # Hold the write lock: another process may be upgrading too.
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc):
                raise
            self._kept_layout(exc)
            return layout  # Read-only: keep the layout.
        try:
            layout = self._layout_of()
            if layout != _KEYED:  # Not upgraded by another process meanwhile.
                origin = "COALESCE(origin, '')" if layout == _ORIGIN else "''"
                self._db.execute(_TABLE.format(name="completions_upgrade"))
                self._db.execute(
                    "INSERT INTO completions_upgrade (namespace, key, origin, value, encoding, name, recorded_at) "
                    f"SELECT namespace, key, {origin}, value, encoding, name, recorded_at FROM completions"
                )
                self._db.execute("DROP TABLE completions")
                # A view or trigger someone built on the table names it, and must not stop the rename back to that name.
                self._db.execute("PRAGMA legacy_alter_table = ON")
                try:
                    self._db.execute("ALTER TABLE completions_upgrade RENAME TO completions")
                finally:
                    self._db.execute("PRAGMA legacy_alter_table = OFF")
                self._db.execute(f"PRAGMA user_version = {_LAYOUT}")
                layout = _KEYED
            self._db.execute("COMMIT")
        except BaseException as exc:
            self._db.execute("ROLLBACK")
            if isinstance(exc, sqlite3.OperationalError) and "locked" not in str(exc):
                self._kept_layout(exc)
                return self._layout_of()  # Read-only after all, or out of room: keep the layout.
            raise
        return layout

    def _kept_layout(self, exc: Exception) -> None:
        """Say that the store keeps the layout of the version that wrote it, as a warning unless it is just read-only."""
        if "readonly" in str(exc) or "read-only" in str(exc):
            logger.debug("checkpoint %s: read-only, so used as it is (%s)", self.path, exc)
            return
        logger.warning(
            "checkpoint %s: could not be upgraded (%s), so it keeps one result per input, as 1.1 did: callables that "
            "share a name but are configured differently share their results there",
            self.path,
            exc,
        )

    def __repr__(self) -> str:
        """Return ``Checkpoint('path', entries=N)``, or a closed marker."""
        if self._closed:
            return f"Checkpoint({self.path!r}, closed)"
        return f"Checkpoint({self.path!r}, entries={self.count()})"

    def __enter__(self) -> Self:
        """Return the store, so ``with Checkpoint(...) as cp:`` reads naturally."""
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Close the store.

        Note:
            Close the *queue* first, so every completion callback has fired —
            ``with Checkpoint(...) as cp, ThreadQueue() as q:`` gets this right,
            since context managers unwind in reverse.
        """
        self.close()

    def is_done(self, namespace: str, key: str) -> bool:
        """``True`` if *key* has already completed under *namespace*."""
        with self._lock:
            self._ensure_open()
            row = self._db.execute("SELECT 1 FROM completions WHERE namespace=? AND key=?", (namespace, key)).fetchone()
        return row is not None

    def lookup(self, namespace: str, keys: Iterable[str]) -> dict[str, Hit]:
        """Fetch every recorded completion among *keys*, in one batched query.

        Args:
            namespace: The namespace to search.
            keys: Candidate keys.

        Returns:
            A mapping of key to :class:`Hit` for the keys that were found.
            Rows whose value cannot be decoded are omitted (and logged), so the
            task runs again rather than yielding a corrupted value.
        """
        return self._fetch(namespace, keys, None)

    def _fetch(self, namespace: str, keys: Iterable[str], origin: str | None) -> dict[str, Hit]:
        """The body of :meth:`lookup`, optionally on behalf of one callable.

        Args:
            namespace: The namespace to search.
            keys: Candidate keys.
            origin: The callable asking (``module.qualname``, plus ``#digest``
                of its configuration when something configures it), or
                ``None``.  When given, completions that a *different* callable,
                or the same one configured differently, or any callable under an
                explicit namespace, recorded are left out: two callables that
                share a name, and so a default namespace, must not restore each
                other's results.  Rows whose origin is unknown (written by 1.1,
                or by hand with :meth:`record`) still count, as the callable's
                own do, the later of the two first.  Without *origin* (an
                explicit namespace, or :meth:`lookup`), every row counts,
                preferring one whose origin is unknown, then the latest.
        """
        keys = list(dict.fromkeys(keys))
        rows: list[tuple[str, Any, str, str | None, float]] = []
        column = "NULLIF(origin, '')" if self._layout != _PLAIN else "NULL"
        with self._lock:
            self._ensure_open()
            for start in range(0, len(keys), _CHUNK):
                chunk = keys[start : start + _CHUNK]
                holes = ",".join("?" * len(chunk))
                rows += self._db.execute(
                    f"SELECT key, value, encoding, {column}, recorded_at FROM completions WHERE namespace=? AND key IN ({holes})",
                    (namespace, *chunk),
                ).fetchall()

        # Each key may have several rows, one per callable that recorded it: the ones this callable may use, best first.
        chosen: dict[str, list[tuple[int, float, Any, str]]] = {}
        others: dict[str, list[str]] = {}
        for key, blob, encoding, recorded_by, recorded_at in rows:
            if recorded_by is None:
                # Origin unknown (written by 1.1, or by hand with record()): anyone may use it.  To a callable it is as
                # good as its own, so the later of the two wins: a result recorded by hand overrides.
                rank = 2 if origin is not None else 1
            elif origin is None or recorded_by == origin:
                rank = 2 if origin is not None else 0  # Its own (or, asked by nobody in particular, anyone's).
            else:
                others.setdefault(key, []).append(recorded_by)
                continue
            chosen.setdefault(key, []).append((rank, recorded_at, blob, encoding))
        code = None if origin is None else origin.partition("#")[0]
        strangers: set[str] = set()
        skipped = reconfigured = shared = 0
        for key, recorders in others.items():
            if key in chosen:
                continue
            codes = {recorded_by.partition("#")[0] for recorded_by in recorders}
            if code in codes:
                reconfigured += 1
            elif codes == {_EXPLICIT}:
                shared += 1
            else:
                skipped += 1
                strangers.update(codes - {_EXPLICIT})

        found: dict[str, Hit] = {}
        for key, candidates in chosen.items():  # Decode outside the lock — it can be slow.
            # The best row that can be handed back: one that cannot (no value, or a value that no longer decodes) gives
            # way to the next, so it never stands in the way of a usable result.
            for _, _, blob, encoding in sorted(candidates, key=lambda row: (row[0], row[1]), reverse=True):
                if encoding == "none":
                    # Recorded without its value. A store that keeps values has nothing to hand back from it.
                    if not self.store_values:
                        found[key] = Hit(None, False)
                        break
                    continue
                try:
                    found[key] = Hit(self._decode(blob), True)
                    break
                except Exception:
                    logger.warning("checkpoint: could not decode a stored value for %s/%s — it is passed over", namespace, key)
        if skipped:
            self._warn(
                (namespace, code, "another callable"),
                "checkpoint: %d result(s) in namespace %r were recorded by %s, not by %s — they will run again; "
                "pass namespace= to keep two callables that share a name apart, or to keep results across a rename",
                skipped,
                namespace,
                ", ".join(sorted(strangers)),
                code,
            )
        if reconfigured:
            self._warn(
                (namespace, code, "configured differently"),
                "checkpoint: %d result(s) in namespace %r were recorded by %s configured differently (another object, "
                "closure, or partial of it) — they will run again; pass namespace= to give each configuration results "
                "of its own, or one shared namespace= if the difference does not matter",
                reconfigured,
                namespace,
                code,
            )
        if shared:
            self._warn(
                (namespace, code, "explicit namespace"),
                "checkpoint: %d result(s) in namespace %r were recorded under an explicit namespace=, not by %s as "
                "it is configured now — they will run again; pass namespace=%r to use them",
                shared,
                namespace,
                code,
                namespace,
            )
        return found

    def _warn(self, topic: tuple[str, str | None, str], message: str, *args: Any) -> None:
        """Log *message* as a warning the first time *topic* comes up in this store, and at debug level after that."""
        with self._lock:
            first = topic not in self._warned
            self._warned.add(topic)
        (logger.warning if first else logger.debug)(message, *args)

    def record(self, namespace: str, key: str, value: Any = None, *, name: str | None = None) -> bool:
        """Record *key* as completed under *namespace*.

        Args:
            namespace: The namespace to record under.
            key: The input key that completed.
            value: The task's return value, recorded when ``store_values`` is set.
            name: Task name, stored purely to make the table readable.

        Returns:
            ``True`` if the completion was written, ``False`` if *value* could
            not be encoded — in which case nothing is recorded and the input
            runs again next time.

        Raises:
            RuntimeError: If the store has been closed.
        """
        return self._store(namespace, key, value, name, None)

    def _store(self, namespace: str, key: str, value: Any, name: str | None, origin: str | None) -> bool:
        """The body of :meth:`record`, noting which callable (``module.qualname``) produced the value, if known."""
        if self.store_values:
            try:
                blob: Any = self._encode(value)
            except Exception as exc:
                logger.warning(
                    "checkpoint: value for %s/%s is not encodable (%s) — not recorded, so it will run again; "
                    "pass store_values=False or a custom encoder=",
                    namespace,
                    key,
                    exc,
                )
                return False
            encoding = "json"
        else:
            blob, encoding = None, "none"

        with self._lock:
            self._ensure_open()
            row = (namespace, key, blob, encoding, name, time.time())
            if self._layout == _KEYED:
                # Replaces only this callable's own row: other configurations keep theirs.
                self._db.execute(
                    "INSERT OR REPLACE INTO completions (namespace, key, value, encoding, name, recorded_at, origin) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (*row, origin or ""),
                )
            elif self._layout == _ORIGIN:
                self._db.execute(
                    "INSERT OR REPLACE INTO completions (namespace, key, value, encoding, name, recorded_at, origin) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (*row, origin),
                )
            else:
                self._db.execute(
                    "INSERT OR REPLACE INTO completions (namespace, key, value, encoding, name, recorded_at) VALUES (?,?,?,?,?,?)", row
                )
        return True

    def count(self, namespace: str | None = None) -> int:
        """Number of recorded completions, in *namespace* or across all of them."""
        with self._lock:
            self._ensure_open()
            if namespace is None:
                row = self._db.execute("SELECT COUNT(*) FROM completions").fetchone()
            else:
                row = self._db.execute("SELECT COUNT(*) FROM completions WHERE namespace=?", (namespace,)).fetchone()
        return int(row[0])

    def namespaces(self) -> tuple[str, ...]:
        """Every namespace present in the store, sorted."""
        with self._lock:
            self._ensure_open()
            rows = self._db.execute("SELECT DISTINCT namespace FROM completions ORDER BY namespace").fetchall()
        return tuple(r[0] for r in rows)

    def clear(self, namespace: str | None = None) -> int:
        """Forget completions so they run again.

        Args:
            namespace: Clear only this namespace, or every one when ``None``.

        Returns:
            How many records were removed.
        """
        with self._lock:
            self._ensure_open()
            if namespace is None:
                cur = self._db.execute("DELETE FROM completions")
            else:
                cur = self._db.execute("DELETE FROM completions WHERE namespace=?", (namespace,))
        return cur.rowcount

    def close(self) -> None:
        """Close the underlying database (idempotent)."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._db.close()

    def _ensure_open(self) -> None:
        """Guard against use after :meth:`close` (call with the lock held).

        Raises:
            RuntimeError: If the store is closed.
        """
        if self._closed:
            raise RuntimeError("checkpoint is closed — close it after the queue has finished, not before")

    def _lookup_for(self, origin: str | None, namespace: str, keys: Iterable[str]) -> dict[str, Hit]:
        """Look *keys* up on behalf of the callable *origin* (``module.qualname``), or of nobody in particular.

        A subclass that overrides :meth:`lookup` gets its own method called,
        exactly as in 1.1; telling callables that share a name apart is a
        feature of the built-in store.
        """
        if type(self).lookup is not Checkpoint.lookup:
            return self.lookup(namespace, keys)
        return self._fetch(namespace, keys, origin)

    def _watch(self, handle: Any, namespace: str, key: str, origin: str | None = None) -> None:
        """Record *key* once *handle* succeeds; failures and cancellations are left unrecorded."""
        overridden = type(self).record is not Checkpoint.record  # Then the subclass's own record() is called, as in 1.1.
        recorded_by = _EXPLICIT if origin is None else origin  # No origin: the caller chose the namespace.

        def _on_done(h: Any) -> None:
            """Completion callback: persist the key only on success."""
            if h.status != "succeeded":
                return
            try:
                value = h.result().value
                if overridden:
                    self.record(namespace, key, value, name=h.name)
                else:
                    self._store(namespace, key, value, h.name, recorded_by)
            except Exception as exc:
                self._lost(exc)

        handle.add_done_callback(_on_done)

    def _lost(self, exc: Exception) -> None:
        """Report a completion that could not be written, without a traceback per task.

        The first failure is logged with its reason; after that only every
        tenfold count is, so a store that was closed too early or is not
        writable does not bury the log.
        """
        try:
            with self._lock:
                self._unrecorded += 1
                lost = self._unrecorded
        except AttributeError:  # A subclass that never ran Checkpoint.__init__ (a store of its own).
            lost = 1
        where = getattr(self, "path", type(self).__name__)
        if lost == 1:
            logger.error(
                "checkpoint %s: a completion could not be recorded (%s: %s) — that input will run again next time",
                where,
                type(exc).__name__,
                exc,
            )
        elif lost in (10, 100, 1_000, 10_000, 100_000, 1_000_000):
            logger.error("checkpoint %s: %d completions could not be recorded so far", where, lost)
