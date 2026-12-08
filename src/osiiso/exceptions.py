"""Public exception hierarchy — the errors osiiso defines descend from :class:`OsiisoError`.

Misuse of the API raises the usual built-ins instead: ``TypeError`` and
``ValueError`` for bad arguments, ``RuntimeError`` for a call made at the
wrong time or from the wrong place, ``TimeoutError`` for a wait that ran out.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .result import TaskResult


class OsiisoError(Exception):
    """Base exception for the osiiso package."""


class ClosedError(OsiisoError):
    """Raised when a task is submitted to a queue that is closed or shutting down."""


class QueueFullError(OsiisoError):
    """Raised when a bounded queue cannot admit a task without blocking unsafely.

    :class:`~osiiso.AsyncQueue` raises immediately whenever it is full, and
    refuses a ``map()`` / ``group()`` that would not fit before submitting any
    of it. Sync queues normally block for capacity, but raise for a reentrant
    submission from one of their own tasks or hooks to prevent a self-deadlock.
    """


class ExecutionError(OsiisoError):
    """Raised when one or more tasks fail (or are cancelled) during execution.

    Attributes:
        results: Tuple of the offending :class:`~osiiso.TaskResult` objects.
    """

    def __init__(self, results: list[TaskResult] | tuple[TaskResult, ...]):
        """Store the offending results and summarise their counts in the message.

        Args:
            results: The failed and/or cancelled results to report.
        """
        self.results = tuple(results)
        failed = sum(1 for r in self.results if r.status == "failed")
        cancelled = len(self.results) - failed
        parts = []
        if failed:
            parts.append(f"{failed} task(s) failed")
        if cancelled:
            parts.append(f"{cancelled} task(s) cancelled")
        super().__init__("; ".join(parts) or "0 task(s) failed")

    def __reduce__(self) -> tuple[Any, ...]:
        """Pickle by the results: the message alone could not rebuild the error in another process."""
        extra = {name: value for name, value in self.__dict__.items() if name != "results"}  # Notes and the like.
        return type(self), (self.results,), extra or None
