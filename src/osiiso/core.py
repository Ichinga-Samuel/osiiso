"""Shared internals: task records, rate limiting, and the submission plane.

Everything here is private.  The three queues compose these pieces so that
submission, option resolution, and fan-out behave identically everywhere.
"""

from __future__ import annotations

import dataclasses
import itertools
import json
import numbers
import os
import re
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from functools import partial
from inspect import isawaitable, iscoroutine, iscoroutinefunction
from logging import getLogger
from typing import Any, Literal, overload

from ._fingerprint import configuration
from .checkpoint import Checkpoint, Hit, canonical_key
from .exceptions import ClosedError, QueueFullError
from .group import _GroupBase
from .handle import _BaseHandle
from .options import TaskOptions, _require_number, resolve_opts
from .result import TaskResult, make_result

logger = getLogger("osiiso")

FailPolicy = Literal["continue", "fail_first"]
QueueMode = Literal["finite", "infinite"]
TimeoutPolicy = Literal["cancel", "complete"]


def _callable_name(fn: Any) -> str:
    """Best-effort human-readable name for a callable or awaitable.

    Args:
        fn: A callable, :func:`functools.partial`, coroutine, or any other awaitable.

    Returns:
        Its ``__name__`` (looking through partials), else the coroutine's code
        name, else its type name.
    """
    if isawaitable(fn):
        code = getattr(fn, "cr_code", None)
        return code.co_name if code is not None else type(fn).__name__
    while isinstance(fn, partial):
        fn = fn.func
    return getattr(fn, "__name__", None) or type(fn).__name__


def _is_async_callable(fn: Any) -> bool:
    """``True`` for a coroutine function (including a partial of one) or an object whose ``__call__`` is ``async def``."""
    if iscoroutinefunction(fn):
        return True
    try:
        call = type(fn).__call__
    except AttributeError:
        return False
    return iscoroutinefunction(call)


def _auto_limit(per_cpu: int, floor: int) -> int:
    """Upper bound on auto-scaled workers: *per_cpu* per core, clamped to ``[floor, 32]``."""
    return max(floor, min(32, (os.cpu_count() or 1) * per_cpu))


def _schedule_target(opts: TaskOptions) -> float | None:
    """Convert ``delay``/``run_at`` into an absolute ``perf_counter`` target.

    Args:
        opts: Options carrying at most one of ``delay`` / ``run_at``.

    Returns:
        The monotonic start time, or ``None`` when the task is not scheduled.
    """
    if opts.delay is not None:
        return time.perf_counter() + opts.delay
    if opts.run_at is not None:
        return time.perf_counter() + max(0.0, opts.run_at - time.time())
    return None


def _describe(exc: BaseException) -> str:
    """``str(exc)`` for a result message, surviving an exception whose own ``__str__`` raises."""
    try:
        return str(exc)
    except BaseException:
        return f"<unprintable {type(exc).__name__}>"


def _require_sync_callback(name: str, cb: Any) -> None:
    """Reject a coroutine function passed where a plain callback is called and not awaited.

    Raises:
        TypeError: If *cb* is a coroutine function (it would return a coroutine that nothing awaits).
    """
    if cb is not None and _is_async_callable(cb):
        raise TypeError(f"{name} must be a plain function, not a coroutine function: it is called, not awaited")


def _emit(cb: Callable[..., Any] | None, *args: Any) -> None:
    """Invoke a user callback, logging (never propagating) exceptions.

    Args:
        cb: The callback to call, or ``None`` to do nothing.
        *args: Positional arguments forwarded to *cb*.
    """
    if cb is None:
        return
    try:
        cb(*args)
    except BaseException:
        logger.exception("callback %r raised", getattr(cb, "__name__", cb))


@dataclass(order=True, slots=True)
class _Task:
    """A queued unit of work, ordered by ``(priority, seq)``.

    A ``fn`` of ``None`` marks a worker-stop sentinel; sentinels sort last so
    real work drains first.
    """

    priority: float
    seq: int
    fn: Any = field(compare=False, default=None)
    args: tuple[Any, ...] = field(compare=False, default=())
    opts: TaskOptions = field(compare=False, default=TaskOptions())
    handle: Any = field(compare=False, default=None)
    #: The submitter's ``contextvars`` context (asyncio engine only).
    ctx: Any = field(compare=False, default=None)


def _stop_task(seq: int) -> _Task:
    """Build a worker-stop sentinel that sorts after every real task.

    Args:
        seq: Tie-breaking sequence number from the queue's counter.

    Returns:
        A :class:`_Task` whose ``fn`` is ``None``.
    """
    return _Task(priority=float("inf"), seq=seq)


class _RateGate:
    """Thread-safe GCRA rate limiter.

    ``reserve()`` books the next execution slot and returns how many seconds
    the caller must sleep before proceeding (0.0 when a token is available).
    The first *burst* calls after an idle period pass immediately.
    """

    __slots__ = ("_interval", "_tau", "_tat", "_lock")

    def __init__(self, rate: float, burst: int = 1) -> None:
        """Configure the gate.

        Args:
            rate: Sustained executions allowed per second.
            burst: Executions allowed back-to-back after an idle period.
        """
        self._interval = 1.0 / rate
        self._tau = (burst - 1) * self._interval
        self._tat = 0.0
        self._lock = threading.Lock()

    def reserve(self) -> float:
        """Book the next execution slot.

        Returns:
            Seconds the caller must sleep before proceeding (``0.0`` if a token is available now).
        """
        with self._lock:
            now = time.perf_counter()
            tat = max(self._tat, now)
            self._tat = tat + self._interval
            return max(0.0, tat - self._tau - now)


def _check_run_args(timeout: float | None, fail_policy: FailPolicy | None) -> None:
    """Validate per-run overrides before mutating queue state.

    Raises:
        TypeError: If *timeout* is not a number.
        ValueError: If *timeout* is not positive and finite, or *fail_policy* is unknown.
    """
    if timeout is not None and _require_number("timeout", timeout) <= 0:
        raise ValueError("timeout must be > 0")
    if fail_policy is not None and fail_policy not in ("continue", "fail_first"):
        raise ValueError("fail_policy must be 'continue' or 'fail_first'")


def _fan(fn: Any, entry: Any) -> tuple[Any, tuple[Any, ...]]:
    """Interpret one map/group element: Mapping → kwargs, tuple → args, else single arg.

    Args:
        fn: The callable being fanned out.
        entry: One element of the input iterable.

    Returns:
        A ``(callable, args)`` pair ready to enqueue.
    """
    if isinstance(entry, Mapping):
        return partial(fn, **entry), ()
    if isinstance(entry, tuple):
        return fn, entry
    return fn, (entry,)


def _group_entry(entry: Any) -> tuple[Any, tuple[Any, ...]]:
    """Split one heterogeneous ``group()`` entry into ``(callable, args)``.

    Raises:
        TypeError: If *entry* is not a non-empty tuple.
    """
    if not isinstance(entry, tuple) or not entry:
        raise TypeError("each group entry must be a tuple of (callable, *args)")
    return entry[0], entry[1:]


# The tail of a default repr: "<module.Session object at 0x000001C2A3B4C5D0>", "<function f at 0x7f3a2b1c4d50>".
_ADDRESS = re.compile(r" at 0x[0-9A-Fa-f]{6,}>")


def _stable_repr(value: Any, depth: int = 0) -> str:
    """``repr(value)``, made the same in every process that builds an equal value.

    Sets are sorted (their order follows string hashing, which is randomised
    per process) and so are dicts (equal dicts compare equal whatever their
    order); containers and dataclasses are rendered element by element, a
    compiled regex by its full pattern (its repr truncates long ones), and an
    object whose repr is a memory address by its type name alone.  Nested
    containers carry their type, so ``[1]`` and ``(1,)`` stay apart.
    """
    kind = type(value).__qualname__
    if depth > 8:
        return f"<{kind}>"
    if isinstance(value, set | frozenset):
        body = "{" + ", ".join(sorted(_stable_repr(v, depth + 1) for v in value)) + "}"
    elif isinstance(value, dict):
        body = "{" + ", ".join(sorted(f"{_stable_repr(k, depth + 1)}: {_stable_repr(v, depth + 1)}" for k, v in value.items())) + "}"
    elif isinstance(value, list | tuple):
        body = "[" + ", ".join(_stable_repr(v, depth + 1) for v in value) + "]"
    elif dataclasses.is_dataclass(value) and not isinstance(value, type):
        body = "(" + ", ".join(f"{f.name}={_stable_repr(getattr(value, f.name), depth + 1)}" for f in dataclasses.fields(value)) + ")"
    elif isinstance(value, re.Pattern):
        body = f"({value.pattern!r}, {value.flags})"
    else:
        text = repr(value)
        # A resource rather than an input: two runs never share one, so only its type can match across them.
        if _ADDRESS.search(text) and not isinstance(value, str | bytes | bytearray):
            return f"<{kind}>"
        return text
    return body if depth == 0 else f"{kind}{body}"


def _bound_value(value: Any) -> Any:
    """A value a :func:`functools.partial` binds, as it appears in a checkpoint key.

    JSON-encodable values (configuration such as ``factor=2``) are kept, so they
    tell one partial from another.  Other values are told apart by a repr made
    stable across processes (see :func:`_stable_repr`) — a ``Decimal``, a
    ``Path``, a ``date``, a dataclass of settings — or by a digest of it when
    it is long.  An object whose repr is a memory address (a session, a
    client) is a resource rather than an input, so it is represented by its
    type name, which stays the same across runs while the object itself does
    not.  The test encodes with ``sort_keys=True`` as
    :func:`~osiiso.checkpoint.canonical_key` does, so a dict whose keys cannot
    be sorted (``{1: "a", "b": 2}``) is handled here too.
    """
    try:
        json.dumps(value, sort_keys=True)
    except (TypeError, ValueError):
        kind = type(value).__qualname__
        try:
            text = _stable_repr(value)
        except Exception:
            return f"<{kind}>"
        if text == f"<{kind}>":
            return text
        if len(text) > 200:
            import hashlib  # Needed only for this rare case; keeps it off the import path.

            text = "blake2b:" + hashlib.blake2b(text.encode("utf-8", "backslashreplace"), digest_size=16).hexdigest()
        return f"<{kind}:{text}>"
    return value


def _call_keyable(fn: Any, args: tuple[Any, ...]) -> list[Any]:
    """JSON-encodable stand-in for a heterogeneous group entry, which holds a live callable.

    The callable is represented by its name, plus any arguments a
    :func:`functools.partial` binds (see :func:`_bound_value`), so two partials
    of one function configured differently never share a key.

    Raises:
        ValueError: For a lambda or a bare awaitable, which carry nothing that
            tells one from the next; such entries need an explicit ``key=``.
    """
    name = _callable_name(fn)
    if isawaitable(fn) or name.startswith("<"):
        kind = "a bare awaitable" if isawaitable(fn) else f"a {name}"
        raise ValueError(f"cannot derive a checkpoint key for {kind} in group([...]): pass key=<callable> to tell the entries apart")
    if not isinstance(fn, partial):
        return [name, list(args)]
    keywords = {k: _bound_value(v) for k, v in fn.keywords.items()}
    return [name, [_bound_value(v) for v in fn.args], keywords, list(args)]


def _same_call(a: tuple[Any, tuple[Any, ...]], b: tuple[Any, tuple[Any, ...]]) -> bool:
    """``True`` if two ``(callable, args)`` entries make the same call, so sharing a checkpoint key is right."""
    (fa, aa), (fb, ab) = a, b
    try:
        if isinstance(fa, partial) and isinstance(fb, partial):
            return bool(fa.func == fb.func and fa.args == fb.args and fa.keywords == fb.keywords and aa == ab)
        return bool(fa == fb and aa == ab)
    except Exception:
        return False


def _origin(fn: Any) -> str:
    """Which callable produced a result: ``module.qualname``, and how it is configured.

    A checkpoint stores it beside each completion recorded under a *default*
    namespace.  The ``module.qualname`` part (looking through partials) tells
    apart two functions that merely share a name; a ``#digest`` of the
    callable's configuration (see :mod:`osiiso._fingerprint`) tells apart
    callables that share their code but are configured differently: bound
    methods of different objects, instances of one callable class, closures
    from one factory, partials of one function.
    """
    code = fn
    while isinstance(code, partial):
        code = code.func
    owner = code if hasattr(code, "__qualname__") else type(code)
    name = f"{getattr(owner, '__module__', None) or '?'}.{owner.__qualname__}"
    config = configuration(fn)
    return name if config is None else f"{name}#{config}"


def _default_namespace(fn: Any) -> str:
    """Default checkpoint namespace for a mapped fan-out: the callable's name.

    Raises:
        ValueError: For a lambda (or any callable whose name starts with ``<``),
            since all of them share one name and would restore each other's results.
    """
    name = _callable_name(fn)
    if name.startswith("<"):
        raise ValueError(f"checkpointing a {name} needs an explicit namespace= — every {name} shares that name")
    return name


def _require_room(needed: int, room: int | None) -> None:
    """Refuse a batch that a bounded, non-blocking queue cannot admit in full.

    Raises:
        ~osiiso.QueueFullError: If *needed* exceeds *room*; nothing has been submitted.
    """
    if room is not None and needed > room:
        raise QueueFullError(f"queue is full: this batch needs more than the {room} free slot(s); nothing was submitted")


def _never_cancels(task_id: str) -> bool:
    """Cancellation hook for handles restored from a checkpoint — they are already done."""
    return False


def _task_key(entry: Any, key_fn: Callable[[Any], Any] | None, keyable: Any = None) -> str:
    """Derive the checkpoint key for one fan-out input.

    Args:
        entry: The original input element, as the user wrote it.
        key_fn: User-supplied key function; it always sees *entry* itself.
        keyable: JSON-encodable stand-in for *entry* when the entry itself is
            not (heterogeneous group tuples carry a callable).

    Returns:
        The key to look up and record this input under.

    Raises:
        TypeError: If *key_fn* returns ``None`` — every such input would share one key.
    """
    if key_fn is not None:
        key = key_fn(entry)
        if key is None:
            raise TypeError("key= returned None for an input: every such input would share one checkpoint key")
        return str(key)
    if keyable is not None:
        return canonical_key(keyable)
    key = canonical_key(entry)
    # _fan splats a tuple but passes a list as one argument, and JSON cannot tell
    # them apart; the prefix keeps them apart (no JSON document starts with "l").
    return "list:" + key if isinstance(entry, list) else key


class _SubmitPlane[H: _BaseHandle, G: _GroupBase[Any]]:
    """Submission API shared by all queues.

    Concrete queues provide ``_push(fn, args, opts) -> handle``,
    ``_cancel_task(task_id) -> bool``, the ``_counter`` and ``_group_ids``
    counters, and the ``_handle_cls`` / ``_group_cls`` class attributes; they
    may extend ``_check_task`` to refuse work they cannot run.
    """

    _group_cls: type[G]
    _handle_cls: type[H]
    _counter: itertools.count[int]
    _group_ids: itertools.count[int]

    def _check_task(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> None:
        """Refuse a submission this queue cannot run, before anything is admitted.

        Raises:
            TypeError: If *fn* is not callable.
        """
        if not callable(fn):
            raise TypeError(f"task must be callable, not {type(fn).__name__}")

    def _push(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> H:
        """Admit one validated task and return its handle — implemented by each concrete queue.

        Raises:
            NotImplementedError: Always; subclasses must override this.
        """
        raise NotImplementedError

    def _enqueue(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> H:
        """Validate and admit one task.

        Returns:
            The handle for the new task.
        """
        self._check_task(fn, args, opts)
        return self._push(fn, args, opts)

    def _admit(self, plan: Iterable[tuple[Any, tuple[Any, ...]]], opts: TaskOptions, room: int | None = None) -> list[H]:
        """Admit a batch, leaving none of it behind if it cannot all be admitted.

        A list is validated in full, and measured against *room*, before its
        first task is admitted.  A lazy iterable is admitted as it is read, so
        a bounded queue's back-pressure still limits how much of the input is
        in memory, and each task is validated as it arrives.  Either way, if
        anything fails part-way (the iterable raises, an entry is refused, the
        queue is shut down or halted meanwhile), the tasks already admitted are
        cancelled, so none is left running with its handle lost.

        Args:
            plan: One ``(callable, args)`` pair per task, in order.
            opts: The resolved options shared by every task.
            room: Free slots, as the caller read them from :meth:`_room` (``None``
                when there is no limit to check).  It is taken from the caller
                rather than read again here: a caller that sliced its input by
                that reading must have the batch judged by the same one.

        Returns:
            One handle per task, in order.
        """
        # map() repeats one callable, so each is checked once — and again if an entry differs in whether it
        # carries arguments, which is all an entry can change about the verdict.
        checked: Any = _require_room  # A sentinel no task can be.
        had_args = False
        eager = False
        if isinstance(plan, list):
            eager = True
            for fn, args in plan:
                if fn is not checked or bool(args) is not had_args:
                    self._check_task(fn, args, opts)
                    checked, had_args = fn, bool(args)
            _require_room(len(plan), room)
        handles: list[H] = []
        try:
            for fn, args in plan:
                if not eager and (fn is not checked or bool(args) is not had_args):
                    self._check_task(fn, args, opts)
                    checked, had_args = fn, bool(args)
                handles.append(self._push(fn, args, opts))
        except BaseException:
            for h in handles:
                h.cancel()
            raise
        return handles

    def _cancel_task(self, task_id: str) -> bool:
        """Cancel the task with *task_id* — implemented by each concrete queue.

        Raises:
            NotImplementedError: Always; subclasses must override this.
        """
        raise NotImplementedError

    def _batch(self, call: Callable[..., Any], /, *args: Any) -> Any:
        """Run a multi-task submission; :class:`~osiiso.SharedQueue` marshals it onto its loop in one hop."""
        return call(*args)

    def _room(self) -> int | None:
        """Free slots when a full queue *raises* on submission, else ``None`` (unbounded, or blocks instead).

        Batches consult it so a bounded :class:`~osiiso.AsyncQueue` admits a
        whole ``map()`` / ``group()`` or none of it.
        """
        return None

    def _make_handle(self, fn: Any, opts: TaskOptions, cancel_fn: Callable[[str], bool], scheduled_for: float | None) -> H:
        """Build a fresh handle for one submission.

        Args:
            fn: The callable (or awaitable) the task runs, used for the default name.
            opts: Fully resolved options for this task.
            cancel_fn: Callback the handle uses to cancel itself.
            scheduled_for: Monotonic start target, or ``None`` if the task is not scheduled.

        Returns:
            A pending handle of the queue's flavour.
        """
        return self._handle_cls(
            task_id=os.urandom(16).hex(),  # 128 random bits, like uuid4().hex, without building a UUID object.
            name=opts.name or _callable_name(fn),
            priority=opts.priority,
            must_complete=opts.must_complete,
            created_at=time.perf_counter(),
            cancel_fn=cancel_fn,
            group_id=opts.group_id,
            detached=opts.detached,
            scheduled_for=scheduled_for,
            metadata=opts.metadata,
        )

    def _new_task(self, fn: Any, args: tuple[Any, ...], opts: TaskOptions) -> _Task:
        """Build a handle and its task record from one submission.

        Args:
            fn: The callable (or awaitable) to run.
            args: Positional arguments for *fn*.
            opts: Fully resolved options for this task.

        Returns:
            The queued :class:`_Task`, with its handle ready to hand back to the caller.
        """
        handle = self._make_handle(fn, opts, self._cancel_task, _schedule_target(opts))
        return _Task(priority=opts.priority, seq=next(self._counter), fn=fn, args=args, opts=opts, handle=handle)

    def _restored_handle(self, fn: Any, opts: TaskOptions, hit: Hit) -> H:
        """Build an already-succeeded handle for an input the checkpoint has seen.

        The task is never submitted, so it costs no worker and never reaches the
        queue's result list.  ``attempts == 0`` distinguishes a restored result
        from one produced by this run.

        Args:
            fn: The callable the input would have run, used only for the name.
            opts: The resolved options for this submission.
            hit: The :class:`~osiiso.checkpoint.Hit` recovered from the store.

        Returns:
            A finished handle carrying the recorded value.
        """
        handle = self._make_handle(fn, opts, _never_cancels, None)
        note = "restored from checkpoint" if hit.has_value else "restored from checkpoint (value not retained)"
        handle._mark_finished(make_result(handle, "succeeded", value=hit.value, message=note))
        return handle

    def _enqueue_tracked(
        self,
        plan: list[tuple[Any, tuple[Any, ...]]],
        keys: list[str],
        opts: TaskOptions,
        cp: Checkpoint,
        namespace: str,
        origin: str | None = None,
    ) -> list[H]:
        """Submit a fan-out, skipping inputs the checkpoint already has.

        Args:
            plan: One ``(callable, args)`` pair per input, in input order.
            keys: The checkpoint key of each input, aligned with *plan*.
            opts: The resolved options shared by every task.
            cp: The checkpoint to consult and record into.
            namespace: Namespace isolating this fan-out from others in the same store.
            origin: The callable's ``module.qualname`` when *namespace* was
                defaulted from its bare name; results another callable recorded
                under that name are then not restored.

        Returns:
            One handle per input, in input order — restored handles for keys
            already recorded, live handles for everything else.
        """
        hits = cp._lookup_for(origin, namespace, keys)
        fresh = [(i, entry) for i, (k, entry) in enumerate(zip(keys, plan, strict=True)) if k not in hits]
        live = iter(self._admit([entry for _, entry in fresh], opts, self._room()))
        todo = {i for i, _ in fresh}
        handles: list[H] = []
        for i, (key, (fn, _)) in enumerate(zip(keys, plan, strict=True)):
            if i in todo:
                handle = next(live)
                cp._watch(handle, namespace, key, origin)
            else:
                handle = self._restored_handle(fn, opts, hits[key])
                if iscoroutine(fn):
                    fn.close()  # A bare coroutine that will never run: release it without a "never awaited" warning.
            handles.append(handle)
        return handles

    def _map(
        self,
        fn: Any,
        iterable: Iterable[Any],
        opts: TaskOptions,
        checkpoint: Checkpoint | None,
        key: Callable[[Any], Any] | None,
        namespace: str | None,
    ) -> list[H]:
        """Fan *fn* out over *iterable* (the body of :meth:`map`); see there for the arguments."""
        if checkpoint is None:
            room = self._room()
            if room is None:
                # Nothing to count: admit as the iterable is read, so back-pressure (or a failure) stops the reading too.
                return self._admit((_fan(fn, e) for e in iterable), opts)
            # A queue that refuses rather than waits must know the count first; one element past the room settles it.
            return self._admit([_fan(fn, e) for e in itertools.islice(iterable, room + 1)], opts, room)
        ns = namespace or _default_namespace(fn)
        entries = list(iterable)
        keys = [_task_key(e, key) for e in entries]
        # A namespace the caller chose is theirs to share; one defaulted from the bare name is checked against its origin.
        origin = None if namespace else _origin(fn)
        return self._enqueue_tracked([_fan(fn, e) for e in entries], keys, opts, checkpoint, ns, origin)

    def _group(
        self,
        tasks: Any,
        iterable: Iterable[Any] | None,
        group_id: str | None,
        opts: TaskOptions,
        checkpoint: Checkpoint | None,
        key: Callable[[Any], Any] | None,
        namespace: str | None,
    ) -> G:
        """Submit a batch as one group (the body of :meth:`group`); see there for the arguments."""
        stable_id = opts.group_id  # A group id the caller chose through opts= names the batch as well as group_id= does.
        gid = group_id or stable_id or f"group-{next(self._group_ids)}"
        if opts.group_id != gid:
            opts = opts.replace(group_id=gid)
        if iterable is not None:
            return self._group_cls(gid, self._map(tasks, iterable, opts, checkpoint, key, namespace))
        if callable(tasks):
            raise TypeError("group(fn) needs the inputs to map over: pass group(fn, iterable), or a list of (fn, *args) tuples")
        entries = list(tasks)
        plan = [_group_entry(e) for e in entries]
        if checkpoint is None:
            return self._group_cls(gid, self._admit(plan, opts, self._room()))
        ns = namespace or group_id or stable_id
        if ns is None:
            raise ValueError(
                "checkpointing group([(fn, *args), ...]) needs a stable name — pass namespace= "
                "(or an explicit group_id=), since a generated group id never matches on resume"
            )
        if key is None:
            keys = [canonical_key(_call_keyable(fn, args)) for fn, args in plan]
            first: dict[str, tuple[Any, tuple[Any, ...]]] = {}
            for k, entry in zip(keys, plan, strict=True):
                if not _same_call(first.setdefault(k, entry), entry):
                    raise ValueError(
                        f"two different entries of this group would share the checkpoint key {k}, so one would be restored "
                        "with the other's result: pass key=<callable> to tell them apart"
                    )
        else:
            keys = [_task_key(e, key) for e in entries]
        return self._group_cls(gid, self._enqueue_tracked(plan, keys, opts, checkpoint, ns))

    def submit(self, fn: Any, /, *args: Any, opts: TaskOptions | None = None, **overrides: Any) -> H:
        """Submit one task and return its handle.

        Positional *args* are forwarded to *fn*; use :func:`functools.partial`
        for keyword arguments.  Option fields may be passed inline
        (``retries=3``) or via *opts*; inline overrides win.

        Args:
            fn: The callable to run (:class:`~osiiso.AsyncQueue` also accepts a bare awaitable).
            *args: Positional arguments for *fn*.
            opts: Base :class:`~osiiso.TaskOptions` to apply.
            **overrides: Individual option fields, overriding *opts*.

        Returns:
            A :class:`~osiiso.TaskHandle` (async queue) or :class:`~osiiso.SyncTaskHandle`.

        Raises:
            TypeError: If *fn* is not something this queue can run, *opts* is
                not a :class:`~osiiso.TaskOptions`, or an override is not one of its fields.
            ~osiiso.ClosedError: If the queue is not accepting tasks.
            ~osiiso.QueueFullError: If a bounded :class:`~osiiso.AsyncQueue` is
                full, or a full sync queue is fed from one of its own tasks.
            RuntimeError: :class:`~osiiso.AsyncQueue` only — if called from a
                thread other than the one running its event loop.
        """
        return self._enqueue(fn, args, resolve_opts(opts, overrides))

    def map(
        self,
        fn: Any,
        iterable: Iterable[Any],
        *,
        opts: TaskOptions | None = None,
        checkpoint: Checkpoint | None = None,
        key: Callable[[Any], Any] | None = None,
        namespace: str | None = None,
        **overrides: Any,
    ) -> list[H]:
        """Submit *fn* once per element and return the handles.

        Elements: ``tuple`` → positional args, ``Mapping`` → keyword args,
        anything else → a single positional arg.

        Args:
            fn: The callable to run for every element.
            iterable: The elements to fan *fn* out over.
            opts: Base :class:`~osiiso.TaskOptions` shared by every task.
            checkpoint: A :class:`~osiiso.Checkpoint` to resume against.
                Elements it has already recorded are not submitted; they come
                back as finished handles carrying the stored value.
            key: Derives the checkpoint key from an element.  Defaults to the
                element's canonical JSON, so pass one when elements are not
                JSON-encodable (or are large).
            namespace: Isolates this fan-out inside the checkpoint.  Defaults
                to the name of *fn* (looking through :func:`functools.partial`);
                required for a lambda.  Give differently configured partials
                of one function their own namespaces.
            **overrides: Individual option fields, overriding *opts*.

        Returns:
            One handle per element, in input order.

        Raises:
            TypeError: If *fn* is not something this queue can run; with a
                checkpoint, if an element is not JSON-encodable and no *key*
                was given, or *key* returns ``None``.
            ValueError: If a lambda is checkpointed without a *namespace*.
            ~osiiso.QueueFullError: If a bounded :class:`~osiiso.AsyncQueue`
                cannot admit the whole batch; nothing is submitted.

        Note:
            If submission fails part-way (the iterable raises, or the queue is
            shut down meanwhile), the tasks already admitted are cancelled.
        """
        return self._batch(self._map, fn, iterable, resolve_opts(opts, overrides), checkpoint, key, namespace)

    def group(
        self,
        tasks: Any,
        iterable: Iterable[Any] | None = None,
        *,
        group_id: str | None = None,
        opts: TaskOptions | None = None,
        checkpoint: Checkpoint | None = None,
        key: Callable[[Any], Any] | None = None,
        namespace: str | None = None,
        **overrides: Any,
    ) -> G:
        """Submit a batch and return a group handle.

        Two forms: ``group([(fn, *args), ...])`` for heterogeneous work, or
        ``group(fn, iterable)`` to map one callable over many inputs.

        Args:
            tasks: ``(callable, *args)`` tuples, or a single callable when *iterable* is given.
            iterable: Elements to map *tasks* over, interpreted as in :meth:`map`.
            group_id: Identifier for the group; generated when omitted.
            opts: Base :class:`~osiiso.TaskOptions` shared by every task.
            checkpoint: A :class:`~osiiso.Checkpoint` to resume against; see :meth:`map`.
            key: Derives the checkpoint key from an entry; see :meth:`map`.
            namespace: Isolates this batch inside the checkpoint.  Defaults to
                the name of *tasks* in the mapped form; in the heterogeneous
                form it must be given explicitly (or via an explicit
                *group_id*), because a generated group id changes every run and
                would never match on resume.
            **overrides: Individual option fields, overriding *opts*.

        Returns:
            A :class:`~osiiso.TaskGroup` (async queue) or :class:`~osiiso.SyncTaskGroup`.

        Raises:
            TypeError: If an entry of *tasks* is not a non-empty tuple (nothing is submitted).
            ValueError: If a heterogeneous batch is checkpointed without a stable namespace.

        Example::

            grp = q.group([(fetch, url), (parse, raw), (save, record)])
            summary = await grp.wait()   # or grp.wait() on sync queues
        """
        return self._batch(self._group, tasks, iterable, group_id, resolve_opts(opts, overrides), checkpoint, key, namespace)

    @overload
    def task(self, fn: Callable[..., Any], /) -> BoundTask[H, G]: ...

    @overload
    def task(self, opts: TaskOptions | None = None, **overrides: Any) -> Callable[[Any], BoundTask[H, G]]: ...

    def task(self, opts: Any = None, **overrides: Any) -> Any:
        """Decorator binding a function to this queue.

        Use it with options, ``@q.task(retries=3)``, or bare, ``@q.task``.

        Args:
            opts: Base :class:`~osiiso.TaskOptions` applied to every call.
            **overrides: Individual option fields, overriding *opts*.

        Returns:
            A decorator that wraps the function in a :class:`BoundTask` (or,
            used bare, the :class:`BoundTask` itself).

        Example::

            @q.task(retries=3, timeout=10)
            async def fetch(url): ...

            handle = fetch("https://example.com")
            handles = fetch.map(["u1", "u2"])
        """
        if opts is not None and not isinstance(opts, TaskOptions) and callable(opts):
            return BoundTask(opts, self, resolve_opts(None, overrides))  # Used bare: @q.task
        eff = resolve_opts(opts, overrides)

        def decorator(fn: Any) -> BoundTask[H, G]:
            """Wrap *fn* so that calling it submits to this queue."""
            return BoundTask(fn, self, eff)

        return decorator


class _QueueBase[H: _BaseHandle, G: _GroupBase[Any]](_SubmitPlane[H, G]):
    """Configuration and bookkeeping shared by the asyncio and thread-coordinated engines.

    Every admitted task that no worker has claimed yet — queued, scheduled, or
    parked — lives in ``_waiting``.  Cancelling one simply withdraws it from
    there: the stale entry left in the ready queue is skipped when a worker
    pops it, so cancellation never has to search or rebuild the queue.
    """

    def __init__(
        self,
        *,
        workers: int | None,
        size: int,
        timeout: float | None,
        mode: QueueMode,
        fail_policy: FailPolicy,
        on_timeout: TimeoutPolicy,
        rate: float | None,
        burst: int,
        auto_limit: int,
        on_start: Callable[[H], Any] | None,
        on_complete: Callable[[TaskResult], Any] | None,
        on_retry: Callable[[H, BaseException], Any] | None,
    ) -> None:
        """Validate and store the configuration every queue accepts.

        Args:
            auto_limit: Upper bound on auto-scaled workers, chosen by the concrete queue.

        Raises:
            ValueError: If any argument falls outside its allowed range.
        """
        for name, count in (("size", size), ("workers", workers), ("burst", burst)):
            if count is not None and (isinstance(count, bool) or not isinstance(count, numbers.Integral)):
                raise TypeError(f"{name} must be an int, not {type(count).__name__}")
        if size < 0:
            raise ValueError("size must be >= 0")
        if workers is not None and workers <= 0:
            raise ValueError("workers must be > 0")
        if timeout is not None and _require_number("timeout", timeout) <= 0:
            raise ValueError("timeout must be > 0")
        if rate is not None and _require_number("rate", rate) <= 0:
            raise ValueError("rate must be > 0")
        if burst < 1:
            raise ValueError("burst must be >= 1")
        for name, hook in (("on_start", on_start), ("on_complete", on_complete), ("on_retry", on_retry)):
            _require_sync_callback(name, hook)
        if mode not in ("finite", "infinite"):
            raise ValueError("mode must be 'finite' or 'infinite'")
        if fail_policy not in ("continue", "fail_first"):
            raise ValueError("fail_policy must be 'continue' or 'fail_first'")
        if on_timeout not in ("cancel", "complete"):
            raise ValueError("on_timeout must be 'cancel' or 'complete'")
        self._workers = workers
        self._auto_limit = auto_limit
        self._size = size
        self._timeout = timeout
        self._mode: QueueMode = mode
        self._fail_policy: FailPolicy = fail_policy
        self._on_timeout: TimeoutPolicy = on_timeout
        self._gate = _RateGate(rate, burst) if rate is not None else None
        self._on_start = on_start
        self._on_complete = on_complete
        self._on_retry = on_retry
        self._results: list[TaskResult] = []
        self._waiting: dict[str, _Task] = {}
        self._running = False
        self._shutting_down = 0  # shutdown() calls in flight; reset() leaves it alone, and refuses while it is set.
        self._group_ids = itertools.count()  # never reset, so generated group ids stay unique for the queue's life
        self._reset_state()

    @property
    def closed(self) -> bool:
        """``True`` after :meth:`shutdown` has completed."""
        return self._closed

    @property
    def results(self) -> tuple[TaskResult, ...]:
        """Snapshot of every :class:`~osiiso.TaskResult` accumulated so far."""
        return tuple(self._results)

    def clear_results(self) -> None:
        """Discard accumulated results to free memory (call it between runs, not during one)."""
        self._results.clear()
        self._mark = 0

    def _reset_state(self) -> None:
        """(Re)initialise the per-lifecycle counters and flags."""
        self._counter = itertools.count()
        self._wids = itertools.count(1)
        self._mark = 0  # Results before this index were reported by an earlier run().
        self._outstanding = 0
        self._accepting = True
        self._halt = False
        self._closed = False
        self._started = False
        self._timed_out = False
        self._stopping = 0  # Calls currently inside _stop_workers.
        self._stops = 0  # Stop sentinels issued and not yet consumed.

    def _backlog(self) -> int:
        """Tasks that are ready or running right now — implemented by each engine.

        Raises:
            NotImplementedError: Always; subclasses must override this.
        """
        raise NotImplementedError

    def _target_workers(self) -> int:
        """How many workers should exist right now: the fixed count, or one per backlogged task."""
        if self._workers is not None:
            return self._workers
        floor = 1 if self._mode == "infinite" else 0
        return max(floor, min(self._auto_limit, self._backlog()))

    def _check_accepting(self) -> None:
        """Guard submission.

        Raises:
            ~osiiso.ClosedError: If the queue is closed, draining, or halted.
        """
        if self._closed or not self._accepting or self._halt:
            raise ClosedError("queue is not accepting tasks")


class BoundTask[H: _BaseHandle, G: _GroupBase[Any]]:
    """A callable bound to a queue by the ``@q.task()`` decorator.

    Calling it submits the wrapped function instead of running it, and
    :meth:`map` / :meth:`group` mirror the queue methods of the same name.
    """

    __slots__ = ("_fn", "_q", "_opts")

    def __init__(self, fn: Any, q: _SubmitPlane[H, G], opts: TaskOptions) -> None:
        """Bind *fn* to queue *q* with the default options *opts*."""
        self._fn = fn
        self._q = q
        self._opts = opts

    def __call__(self, *args: Any, **overrides: Any) -> H:
        """Submit one call of the bound function.

        Args:
            *args: Positional arguments for the function.
            **overrides: Option fields overriding the bound defaults.

        Returns:
            The handle for the submitted task.
        """
        return self._q._enqueue(self._fn, args, resolve_opts(self._opts, overrides))

    def map(
        self,
        iterable: Iterable[Any],
        *,
        checkpoint: Checkpoint | None = None,
        key: Callable[[Any], Any] | None = None,
        namespace: str | None = None,
        **overrides: Any,
    ) -> list[H]:
        """Submit the bound function once per element; returns one handle each.

        *checkpoint*, *key*, and *namespace* behave exactly as in :meth:`_SubmitPlane.map`.
        """
        return self._q.map(self._fn, iterable, opts=self._opts, checkpoint=checkpoint, key=key, namespace=namespace, **overrides)

    def group(
        self,
        iterable: Iterable[Any],
        *,
        checkpoint: Checkpoint | None = None,
        key: Callable[[Any], Any] | None = None,
        namespace: str | None = None,
        **overrides: Any,
    ) -> G:
        """Submit the bound function once per element as one group; returns the group handle.

        *checkpoint*, *key*, and *namespace* behave exactly as in :meth:`_SubmitPlane.map`.
        """
        return self._q.group(self._fn, iterable, opts=self._opts, checkpoint=checkpoint, key=key, namespace=namespace, **overrides)

    @property
    def __name__(self) -> str:
        """Name of the wrapped function."""
        return _callable_name(self._fn)

    def __repr__(self) -> str:
        """Return ``BoundTask('name')``."""
        return f"BoundTask({self.__name__!r})"
