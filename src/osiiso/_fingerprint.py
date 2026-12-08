"""How a callable is configured: lets a checkpoint tell apart callables that share their code.

Under a default namespace a checkpoint ties each result to the callable that
produced it.  The callable's code is named by ``module.qualname``, but bound
methods of different objects, instances of one callable class, closures from
one factory, and partials of one function share their code while computing
different things.  :func:`configuration` digests what configures such a
callable, the same way in every process, so that each configuration keeps its
own results.  Its sources are:

* the object a method is bound to (for a classmethod, the class), and a
  callable object itself, read attribute by attribute;
* the values a closure captures, and the function a decorator wraps
  (``__wrapped__``); for a function made at run time (inside another
  function, or a lambda), also its default arguments;
* the arguments a :func:`functools.partial` binds.

A function counts by its name when that name leads back to it.  When it does
not (a lambda, a function made by ``exec`` or a template engine, one of several
same-named definitions), what tells it apart counts too: which of its
enclosing function's definitions it is, or a digest of its code.

Values are described by content: numbers, strings, dates, paths and the like by
their value; enum members and loggers by name; containers element by element
(sets sorted, dicts and sequences in their own order); buffers (bytes, arrays)
by a digest of their bytes; functions and methods by their name and, in turn,
their own configuration; objects by their attributes (``vars()``, or
``__getstate__()`` when their own class defines one), less values a class
computes from the others (``functools.cached_property``).  An object from a
library (the standard library, or an installed package other than the
callable's own) counts by its attributes only when they are plain data: one
that holds a resource anywhere inside (a session, a lock, a connection, an
event loop) counts by its type alone, so the new one a restarted process
creates still matches.  Known resources (threads, locks, sockets, files,
event loops, executors, weak references, random number generators, ...)
always count by type, and so does state a library gathers as it runs (a
cookie jar).  Types are named with their module.

Each object, function, and dict, list, or set that an object or a callable
holds, is read the first time it is described and remembered for as long as it
lives: wherever it appears again (held by another object, a new partial, a
retried closure) it reads the same, so state gained as tasks run (a cache, a
counter) does not make a retry in the same process, or a later stage of a
resumed run, look like another configuration.  A restarted process builds its
values afresh and reads them in the same state.  What a value holds is read
before the value itself, in a loop rather than by recursion, so long chains of
objects are read in full, and an object that refers back to another one being
read is read the same whichever of the two comes first.
"""

from __future__ import annotations

import collections
import datetime
import decimal
import enum
import fractions
import functools
import hashlib
import inspect
import io
import logging
import os
import pathlib
import pickle
import re
import site
import sys
import sysconfig
import threading
import types
import uuid
import weakref
from collections.abc import Iterable, Iterator
from functools import partial
from typing import Any, NamedTuple

__all__ = ["configuration", "describe"]

logger = logging.getLogger("osiiso")

# A memory address in a repr: "<app.Session object at 0x000001C2A3B4C5D0>", "<sha256 _hashlib.HASH object @ 0x7f3a2b1c4d50>".
_ADDRESS = re.compile(r"(?:\bat|@)\s+0x[0-9A-Fa-f]{6,}\b")
# Numbers: described by their value, whatever a subclass's repr shows.
_NUMBERS = (int, float, complex, decimal.Decimal, fractions.Fraction)
# Other values whose repr states their content.
_VALUES = (type(None), datetime.date, datetime.time, datetime.timedelta, datetime.tzinfo, uuid.UUID, pathlib.PurePath, range, slice)
# Containers described element by element.
_CONTAINERS = (set, frozenset, dict, types.MappingProxyType, list, tuple, collections.deque)
# Containers whose content can change: like an object, read once when an object or a callable holds one.
_MUTABLE = (dict, list, set, collections.deque, bytearray)
_PROXIES = (weakref.ProxyType, weakref.CallableProxyType)
_SCALARS = frozenset({int, float, complex, str, bytes, bool, type(None)})  # Pickle the same in every process.
_FUNCTIONS: tuple[type, ...] = (
    types.FunctionType,
    types.MethodType,
    types.BuiltinFunctionType,
    types.MethodWrapperType,
    types.WrapperDescriptorType,
    types.MethodDescriptorType,
    types.ClassMethodDescriptorType,
) + ((functools._lru_cache_wrapper,) if isinstance(getattr(functools, "_lru_cache_wrapper", None), type) else ())
_DEPTH = 32  # Containers nested in one another within one reading before the rest is described by a digest.
_PARTS = 20_000  # Parts one reading describes before the rest is described by a digest.
_SHORT = 256  # Strings longer than this are described by a digest.
_REMEMBER = 512  # Readings longer than this are remembered by a digest of their text.
_KEEP = 16_384  # Values that cannot be weakly referenced: at most this many readings kept, with the values, while in use.
_NO_STATE = object()


class _TooLarge(Exception):
    """A value with more parts than a reading may describe."""


class _Local(NamedTuple):
    """A reading that refers back to a value still being read: valid within one reading only."""

    text: str
    data: bool
    cycles: frozenset[tuple[int, str]]
    value: Any
    kind: str


@functools.cache
def _resources() -> tuple[type, ...]:
    """Types that count by type whatever their state says: it holds handles, ids, or randomness of this process."""
    import asyncio
    import concurrent.futures
    import mmap
    import multiprocessing.process
    import queue
    import random
    import selectors
    import socket
    import subprocess

    found: list[type] = [
        threading.Thread,
        threading.Condition,
        threading.Event,
        threading.Semaphore,
        threading.Barrier,
        threading.local,
        type(threading.Lock()),
        type(threading.RLock()),
        socket.socket,
        io.IOBase,
        mmap.mmap,
        selectors.BaseSelector,
        multiprocessing.process.BaseProcess,
        subprocess.Popen,
        asyncio.AbstractEventLoop,
        asyncio.Future,
        concurrent.futures.Executor,
        concurrent.futures.Future,
        queue.Queue,
        queue.SimpleQueue,
        weakref.ref,
        weakref.ProxyType,
        weakref.CallableProxyType,
        weakref.WeakSet,
        weakref.WeakKeyDictionary,
        weakref.WeakValueDictionary,
        random.Random,
        types.GeneratorType,
        types.CoroutineType,
        types.AsyncGeneratorType,
        types.FrameType,
        types.TracebackType,
    ]
    try:
        import ctypes

        pointers = (getattr(ctypes, "_Pointer", None), getattr(ctypes, "_CFuncPtr", None))  # Addresses of this process.
        found += [kind for kind in pointers if isinstance(kind, type)] + [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_wchar_p]
    except Exception:  # pragma: no cover - ctypes is optional on some platforms.
        pass
    return tuple(found)


@functools.cache
def _transient() -> tuple[type, ...]:
    """Library types whose state is what they gathered as they ran (cookies, timestamps): by type, as plain data."""
    import http.cookiejar

    return (http.cookiejar.CookieJar, http.cookiejar.CookiePolicy)


@functools.cache
def _library_dirs() -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Where installed packages live, and where the standard library lives."""
    paths = sysconfig.get_paths()
    installed = {paths[name] for name in ("purelib", "platlib") if paths.get(name)}
    for getter in (site.getsitepackages, site.getusersitepackages):
        try:
            result = getter()
        except Exception:
            continue
        installed.update([result] if isinstance(result, str) else result)
    stdlib = {paths[name] for name in ("stdlib", "platstdlib") if paths.get(name)}

    def normal(path: str) -> str:
        return os.path.normcase(os.path.realpath(path)).rstrip("\\/") + os.sep

    return tuple(map(normal, installed)), tuple(map(normal, stdlib))


@functools.cache
def _source_of(module: str) -> str:
    """Where *module* comes from: ``"stdlib"``, ``"installed"`` (a package), or ``"user"`` (the caller's own code)."""
    if module == "__main__":
        return "user"
    top = module.partition(".")[0]
    if top in ("osiiso", "builtins"):
        return "stdlib"
    loaded = sys.modules.get(module)
    file = getattr(loaded, "__file__", None)
    if not file:
        paths = list(getattr(loaded, "__path__", None) or ())  # A namespace package.
        file = paths[0] if paths else None
    if not file:
        if top in sys.stdlib_module_names or module in sys.builtin_module_names:
            return "stdlib"
        return "user"  # Not imported the usual way (a plugin loaded by path): reading it in full is the safe side.
    path = os.path.normcase(os.path.realpath(file))
    installed, stdlib = _library_dirs()
    if path.startswith(installed):
        return "installed"
    if path.startswith(stdlib):
        return "stdlib"
    return "user"


_context = threading.local()  # The top-level packages of the callable being read: its own code, even when installed.


def _is_library(module: str | None) -> bool:
    """``True`` for code from the standard library or an installed package that is not the callable's own."""
    if not module:
        return True
    source = _source_of(module)
    if source == "installed" and module.partition(".")[0] in getattr(_context, "users", ()):
        return False
    return source != "user"


def _digest(data: bytes | memoryview) -> str:
    """A short, stable digest of *data*."""
    return hashlib.blake2b(data, digest_size=16).hexdigest()


def _text_digest(text: str) -> str:
    """A short, stable digest of *text*."""
    return _digest(text.encode("utf-8", "surrogatepass"))


def _kind(cls: type) -> str:
    """How a type is named in a description: ``module.qualname``, or the bare name of a builtin."""
    module = getattr(cls, "__module__", None)
    name = getattr(cls, "__qualname__", None) or getattr(cls, "__name__", None) or "?"
    return name if module in (None, "builtins") else f"{module}.{name}"


def _qualified(obj: Any) -> str:
    """``module.qualname`` of a function, class, or method (not of what a method is bound to)."""
    module = _attribute(obj, "__module__")
    name = _attribute(obj, "__qualname__") or _attribute(obj, "__name__") or _kind(type(obj))
    return str(name) if module in (None, "builtins") else f"{module}.{name}"


def _attribute(obj: Any, name: str) -> Any:
    """``getattr(obj, name, None)``, also when looking it up raises something else."""
    try:
        return getattr(obj, name, None)
    except Exception:
        return None


def _exposes_bytes(value: Any) -> bool:
    """``True`` for a value that exposes its bytes (bytes, arrays), without reading them."""
    try:
        memoryview(value).release()
    except Exception:
        return False
    return True


def _buffer(value: Any) -> str:
    """``[format, shape]#digest`` for a value that exposes its bytes."""
    with memoryview(value) as view:
        try:
            digest = _digest(view)
        except (TypeError, ValueError, BufferError):  # Not contiguous: hash a copy.
            digest = _digest(view.tobytes())
        return f"[{view.format}{list(view.shape or ())}]#{digest}"


def _is_function(value: Any) -> bool:
    """``True`` for a function or method (not for a callable object, even one that binds like a method)."""
    return isinstance(value, _FUNCTIONS)


def _category(value: Any) -> str:
    """What kind of value *value* is, for describing it."""
    cls = type(value)
    if cls in _PROXIES:  # Asking a dead proxy anything else raises.
        return "resource"
    if isinstance(value, str):
        return "str"
    if isinstance(value, enum.Enum):
        return "enum"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, _NUMBERS):
        return "number"
    if isinstance(value, _VALUES):
        return "value"
    if isinstance(value, type):
        return "type"
    if isinstance(value, types.ModuleType):
        return "module"
    if issubclass(cls, partial):  # Not isinstance(): a mock may claim to be one.
        return "partial"
    if _is_function(value):
        return "function"
    if isinstance(value, _transient()):
        return "transient"
    if isinstance(value, _resources()):
        return "resource" if _is_library(cls.__module__) else "object"  # A subclass of the caller's own: what it adds.
    if isinstance(value, decimal.Context):
        return "context"
    if isinstance(value, logging.Logger):
        return "logger"
    if _exposes_bytes(value):
        return "buffer"
    if isinstance(value, _CONTAINERS):
        return "container"
    if isinstance(value, re.Pattern):
        return "pattern"
    return "object"


def _attrs(value: Any) -> dict[str, Any]:
    """An object's own attributes: its ``__dict__`` and its slots (a private slot under its stored name)."""
    found: dict[str, Any] = {}
    try:
        found.update(object.__getattribute__(value, "__dict__"))
    except Exception:
        pass
    for cls in type(value).__mro__:
        slots = vars(cls).get("__slots__", ())
        for slot in (slots,) if isinstance(slots, str) else slots:
            if slot in ("__dict__", "__weakref__"):
                continue
            stored = f"_{cls.__name__.lstrip('_')}{slot}" if slot.startswith("__") and not slot.endswith("__") else slot
            try:
                found.setdefault(stored, object.__getattribute__(value, stored))
            except Exception:
                continue
    return found


def _defines_getstate(cls: type) -> bool:
    """``True`` when one of the caller's own classes in *cls*'s hierarchy defines ``__getstate__``."""
    for klass in cls.__mro__:
        if "__getstate__" in vars(klass):
            return klass is not object and not _is_library(klass.__module__)
    return False


def _state(value: Any, own: bool) -> Any:
    """The state that describes *value*, or ``_NO_STATE``.

    For one of the caller's own classes (*own*): its attributes, unless one of
    the caller's classes defines ``__getstate__`` (to leave something out).
    For a library object: its state as pickling sees it (``__getstate__()``),
    which a library uses to leave out what it holds only while running; the
    default one's ``(__dict__, slots)`` pair is merged into one mapping.
    """
    if own and not _defines_getstate(type(value)):
        return _attrs(value) or _NO_STATE
    try:
        state = value.__getstate__()
    except Exception:
        return (_attrs(value) or _NO_STATE) if own else _NO_STATE
    if state is None:
        return _NO_STATE
    if type(value).__getstate__ is object.__getstate__ and isinstance(state, tuple) and len(state) == 2:
        merged = dict(state[0] or {})
        merged.update(state[1])
        return merged
    return state


def _derived(cls: type) -> set[str]:
    """Attributes the class computes from the others on first use (``functools.cached_property``): not configuration."""
    found: set[str] = set()
    for klass in cls.__mro__:
        for name, attr in vars(klass).items():
            if isinstance(attr, functools.cached_property):
                found.add(attr.attrname or name)
    return found


def _reduced(value: Any) -> Any:
    """How a type of its own pickles *value* (``__reduce_ex__``), for objects without a state of their own."""
    kind = type(value)
    if kind.__reduce_ex__ is object.__reduce_ex__ and kind.__reduce__ is object.__reduce__:
        return _NO_STATE
    try:
        reduced = value.__reduce_ex__(4)
    except Exception:
        return _NO_STATE
    if not isinstance(reduced, tuple):
        return _NO_STATE
    return reduced[:3]  # The callable, its arguments, and the state; later items are one-shot iterators.


def _stateless(value: Any) -> bool:
    """``True`` for an object that pickles with no state (a sentinel, an empty helper): it hides nothing."""
    try:
        reduced = object.__reduce_ex__(value, 4)
    except Exception:  # It will not say what it holds (a C object of a library): opaque.
        return False
    return isinstance(reduced, tuple) and len(reduced) > 2 and not reduced[2]


def _contents(cell: types.CellType) -> Any:
    """What a closure cell holds (an unfilled one reads as ``None``)."""
    try:
        return cell.cell_contents
    except ValueError:
        return None


def _made_at_run_time(code: types.CodeType) -> bool:
    """``True`` for code of a function defined inside another, or of a lambda (its defaults configure it)."""
    return "<locals>" in code.co_qualname or "<lambda>" in code.co_qualname


def _defaults(func: Any, code: types.CodeType) -> list[tuple[str, Any]]:
    """The default arguments of a function made at run time, labelled.

    A factory configures what it returns through them (``def scale(x, f=factor)``)
    as it does through a closure.  A function defined at module or class level
    takes its defaults from its code, which is not tracked.  The code's own
    qualname decides: ``functools.wraps`` may have copied another one.
    """
    if not _made_at_run_time(code):
        return []
    found: list[tuple[str, Any]] = [("", value) for value in _attribute(func, "__defaults__") or ()]
    found += [(f"{name}=", value) for name, value in sorted((_attribute(func, "__kwdefaults__") or {}).items())]
    return found


def _codes(code: types.CodeType) -> Iterator[types.CodeType]:
    """*code* and the code of everything defined inside it, in the order of definition."""
    yield code
    for const in code.co_consts:
        if isinstance(const, types.CodeType):
            yield from _codes(const)


def _lookup(namespace: Any, dotted: str) -> Any:
    """What *dotted* (``name.name...``) names in a module's globals, looked up without running descriptors."""
    if not isinstance(namespace, dict):
        return None
    first, *rest = dotted.split(".")
    found = namespace.get(first)
    for name in rest:
        if found is None:
            return None
        try:
            found = inspect.getattr_static(found, name)
        except Exception:
            return None
    return found


def _unwrapped(obj: Any) -> Iterator[Any]:
    """*obj*, then what it wraps (a staticmethod or classmethod's function, a property's getter, ``__wrapped__``)."""
    for _ in range(64):
        if obj is None:
            return
        yield obj
        if isinstance(obj, property):
            obj = obj.fget
        else:
            obj = _attribute(obj, "__func__") or _attribute(obj, "__wrapped__")


def _definition(func: Any, code: types.CodeType) -> int | None:
    """Which of its enclosing function's same-named definitions *func* is: ``-1`` when there is one, ``None`` if unknown."""
    outer = _lookup(_attribute(func, "__globals__"), code.co_qualname.partition(".<locals>.")[0])
    for candidate in _unwrapped(outer):
        outer_code = _attribute(candidate, "__code__")
        if not isinstance(outer_code, types.CodeType):
            continue
        same = [made for made in _codes(outer_code) if made.co_qualname == code.co_qualname]
        for index, made in enumerate(same):
            if made is code:
                return -1 if len(same) == 1 else index
    return None


def _leads_back(func: Any, code: types.CodeType) -> bool:
    """``True`` when the name *func* was defined under (``module.qualname``) still leads to it, through decorators."""
    for found in _unwrapped(_lookup(_attribute(func, "__globals__"), code.co_qualname)):
        if found is func:
            return True
        cells = _attribute(found, "__closure__") or ()  # A decorator without functools.wraps keeps it in its closure.
        if any(_contents(cell) is func for cell in cells):
            return True
        try:
            held = object.__getattribute__(found, "__dict__")  # A class-based decorator keeps it as an attribute.
        except Exception:
            held = {}
        if any(value is func for value in list(held.values())):
            return True
    return False


def _const(value: Any) -> str:
    """A code constant, written the same way in every process (a frozenset of constants sorted)."""
    if isinstance(value, types.CodeType):
        return _code(value)
    if isinstance(value, frozenset):
        return "frozenset{" + ", ".join(sorted(map(_const, value))) + "}"
    if isinstance(value, tuple):
        return "(" + ", ".join(map(_const, value)) + ")"
    return repr(value)


@functools.lru_cache(maxsize=1024)
def _code(code: types.CodeType) -> str:
    """A digest of what *code* does, not where it is: its bytecode, constants, and names (not its file or lines)."""
    parts = [
        code.co_code.hex(),
        _const(code.co_consts),
        repr((code.co_names, code.co_varnames, code.co_freevars, code.co_cellvars)),
        repr((code.co_flags, code.co_argcount, code.co_posonlyargcount, code.co_kwonlyargcount)),
    ]
    return _text_digest("\n".join(parts))


def _identity(func: Any, code: types.CodeType) -> str | None:
    """What tells *func* apart from other functions of its name, when its name does not; ``None`` when it does."""
    filename = code.co_filename
    if filename.startswith("<") and not filename.startswith("<frozen"):  # Made by exec, or a template engine.
        return f"code={_code(code)}"
    if "<lambda>" in code.co_qualname or "<genexpr>" in code.co_qualname:
        return f"code={_code(code)}"
    if ".<locals>." in code.co_qualname:
        index = _definition(func, code)
        if index is None:  # Its enclosing function cannot be found: its code tells it apart.
            return f"code={_code(code)}"
        return None if index < 0 else f"definition={index}"
    return None if _leads_back(func, code) else f"code={_code(code)}"


def _is_singledispatch(fn: Any, code: types.CodeType) -> bool:
    """``True`` for a :func:`functools.singledispatch` function (its closure holds a cache, not configuration)."""
    return code.co_qualname == "singledispatch.<locals>.wrapper" and _attribute(fn, "registry") is not None


def _canonical(value: Any, depth: int = 0) -> Any:
    """*value* rebuilt to pickle the same in every process: containers tagged by type, sets as sorted lists.

    (A pickler's ``reducer_override`` is not consulted for plain sets, so they are rebuilt beforehand.)
    """
    if depth > 256:
        raise RecursionError("too deep to pickle canonically")
    if isinstance(value, set | frozenset):
        items = [_canonical(item, depth + 1) for item in value]
        return _kind(type(value)), sorted(items, key=lambda item: pickle.dumps(item, protocol=5))
    if isinstance(value, dict):
        if all(type(k) in _SCALARS and type(v) in _SCALARS for k, v in value.items()):  # Nothing inside to reorder.
            return _kind(type(value)), list(value.items())
        return _kind(type(value)), [(_canonical(k, depth + 1), _canonical(v, depth + 1)) for k, v in value.items()]
    if isinstance(value, list | tuple | collections.deque):
        if all(type(item) in _SCALARS for item in value):  # Nothing inside to reorder.
            return _kind(type(value)), value
        return _kind(type(value)), [_canonical(item, depth + 1) for item in value]
    if type(value) in _SCALARS or isinstance(value, type | types.ModuleType | enum.Enum | partial) or _is_function(value):
        return value
    attrs = _attrs(value)  # An object: its attributes, so that sets it holds are put in order too.
    if attrs:
        return _kind(type(value)), [(name, _canonical(attrs[name], depth + 1)) for name in sorted(attrs)]
    return value


def _canonical_pickle(value: Any) -> bytes:
    """*value*'s pickle, with sets in a fixed order."""
    return pickle.dumps(_canonical(value), protocol=5)


def _large(value: Any) -> tuple[str, bool]:
    """Stand-in for a value too large (or too deep) to describe part by part: a digest of its content."""
    kind = _kind(type(value))
    try:
        return f"<{kind} pickled#{_digest(_canonical_pickle(value))}>", True
    except Exception:
        pass
    describer = _Describer({}, {}, inline=True, allowance=_PARTS * 50)
    try:
        text, data = describer.describe(value, 0)
    except Exception:
        try:
            size = f" of {len(value)}"
        except Exception:
            size = ""
        logger.debug("checkpoint: a %s is too large to describe; it counts by its type and size", kind)
        return f"<{kind}{size}, too large to describe>", False
    return f"<{kind} described#{_text_digest(text)}>", data


class _Describer:
    """Reads one value, the same way in every process; what it holds is read first (see :func:`_read`)."""

    __slots__ = ("left", "active", "seen", "missing", "cycles", "stack", "local", "ignore", "inline")

    def __init__(
        self,
        stack: dict[tuple[int, str], tuple[Any, str]],
        local: dict[tuple[int, str], _Local],
        ignore: frozenset[tuple[int, str]] = frozenset(),
        *,
        inline: bool = False,
        allowance: int = _PARTS,
    ) -> None:
        """Start a reading.

        Args:
            stack: The values being read, the innermost last: a reference back
                to one of them is a cycle.
            local: Readings made during this reading that refer back to a value
                still being read.
            ignore: Values whose remembered readings are not to be used: the
                other members of a cycle being read each on its own.
            inline: Read what the value holds right away (by recursion, depth
                bounded) instead of leaving it to :func:`_read`.
            allowance: How many parts the reading may describe.
        """
        self.left = allowance
        self.active: set[int] = set()  # Containers (and, inline, values) being described: a reference back is a cycle.
        self.seen: dict[int, tuple[str, bool, int]] = {}  # Containers described in this reading, with their cost.
        self.missing: list[tuple[Any, str]] = []  # Values held that have no reading yet: read them, then retry.
        self.cycles: set[tuple[int, str]] = set()  # Values being read that this reading refers back to.
        self.stack = stack
        self.local = local
        self.ignore = ignore
        self.inline = inline

    def run(self, value: Any, kind: str, depth: int = 0) -> tuple[str, bool]:
        """Read *value* as *kind* (``"callable"``, ``"function"``, ``"class"``, ``"source"``, ``"object"``, ``"held"``)."""
        if kind == "callable":
            return self._callable(value)
        if kind == "function":
            return self._function(value, depth)
        if kind == "class":
            return self._class(value, depth)
        if kind == "held":
            return self._describe(value, depth)
        return self._object(value, kind == "source", depth)

    def describe(self, value: Any, depth: int) -> tuple[str, bool]:
        """Describe *value*: ``(text, is_data)``, where *is_data* is ``False`` when some part counted only by its type.

        Raises:
            _TooLarge: If the reading has used up its allowance of parts.
        """
        self.left -= 1
        if self.left < 0:
            raise _TooLarge
        try:
            return self._describe(value, depth)
        except (_TooLarge, RecursionError):
            raise
        except Exception:  # One part that will not be described counts by its type; the rest still counts.
            logger.debug("checkpoint: could not describe a %s; it counts by its type", _kind(type(value)), exc_info=True)
            return f"<{_kind(type(value))}>", False

    def held(self, value: Any, depth: int) -> tuple[str, bool]:
        """Describe a value an object or a callable holds: one whose content can change is read once, like an object."""
        try:
            mutable = type(value) not in _PROXIES and isinstance(value, _MUTABLE)
        except Exception:
            mutable = False
        if not mutable:
            return self.describe(value, depth)
        self.left -= 1
        if self.left < 0:
            raise _TooLarge
        return self._hop(value, "held", depth)

    def _describe(self, value: Any, depth: int) -> tuple[str, bool]:
        """The body of :meth:`describe`."""
        if depth > _DEPTH:
            if self.inline:
                return f"<{_kind(type(value))}, too deep to describe>", False
            return _large(value)  # Deeper than descriptions go: its content still counts, by a digest.
        category = _category(value)
        cls = type(value)
        kind = _kind(cls)
        if category == "str":
            text = str.__repr__(value) if len(value) <= _SHORT else f"str[{len(value)}]#{_text_digest(value)}"
            return self._subclass(value, str, text, depth)
        if category == "enum":
            if value.name is not None:
                return f"{kind}.{value.name}", True
            text, data = self.describe(value.value, depth + 1)  # A flag combination without a name of its own.
            return f"{kind}({text})", data
        if category == "bool":
            return repr(bool(value)), True
        if category == "number":
            base = next(number for number in _NUMBERS if isinstance(value, number))
            text = hex(value) if base is int and abs(value).bit_length() > 10_000 else base.__repr__(value)
            return self._subclass(value, base, text, depth)
        if category == "value":
            text = repr(value)
            if _ADDRESS.search(text):  # A subclass whose repr does not say what it holds (a tzinfo): its state does.
                return self._hop(value, "object", depth)
            return (text, True) if cls in _VALUES else self._extra(value, text, True, depth)
        if category == "type":
            return self._type(value, depth), True
        if category == "module":
            return f"module {value.__name__}", True
        if category == "partial":
            return self._partial(value, depth)
        if category == "function":
            return self._hop(value, "function", depth)
        if category == "transient":
            return f"<{kind}>", True
        if category == "resource":
            return f"<{kind}>", False
        if category == "context":
            traps = sorted(signal.__name__ for signal, on in value.traps.items() if on)
            return (
                f"{kind}(prec={value.prec}, rounding={value.rounding}, Emin={value.Emin}, Emax={value.Emax}, "
                f"capitals={value.capitals}, clamp={value.clamp}, traps={traps})"
            ), True
        if category == "logger":
            return f"{kind}({value.name!r})", True
        if category == "buffer":
            return self._extra(value, f"{kind}{_buffer(value)}", True, depth)
        if category == "container":
            return self._container(value, depth)
        if category == "pattern":
            return f"{kind}({value.pattern!r}, {value.flags})", True
        return self._hop(value, "object", depth)

    def _subclass(self, value: Any, base: type, text: str, depth: int) -> tuple[str, bool]:
        """*text* for a value of type *base*; for a subclass, its type and its own attributes too."""
        if type(value) is base:
            return text, True
        return self._extra(value, f"{_kind(type(value))}({text})", True, depth)

    def _extra(self, value: Any, text: str, data: bool, depth: int) -> tuple[str, bool]:
        """Add the attributes of a subclass of a value or container (a callable dict, say) to its description."""
        attrs = _attrs(value)
        if not attrs:
            return text, data
        more, mdata = self._attributes(attrs, depth)
        return f"{text}({more})", data and mdata

    def _attributes(self, attrs: dict[str, Any], depth: int) -> tuple[str, bool]:
        """``key=value, ...`` for attributes (sorted by name); an attribute too large is described by a digest."""
        parts: list[tuple[str, tuple[str, bool]]] = []
        for key in sorted(attrs):
            item = attrs[key]
            try:
                parts.append((key, self.held(item, depth + 1)))
            except _TooLarge:
                parts.append((key, _large(item)))
        return ", ".join(f"{key}={t}" for key, (t, _) in parts), all(d for _, (_, d) in parts)

    def _container(self, value: Any, depth: int) -> tuple[str, bool]:
        """A container, element by element; one shared within the reading is described once."""
        key = id(value)
        if key in self.active:
            return f"<cycle {_kind(type(value))}>", True
        known = self.seen.get(key)
        if known is not None:
            text, data, cost = known
            self.left -= cost  # Its text appears again: it counts again.
            if self.left < 0:
                raise _TooLarge
            return text, data
        start = self.left
        self.active.add(key)
        try:
            text, data = self._elements(value, depth)
        finally:
            self.active.discard(key)
        self.seen[key] = (text, data, start - self.left)
        return text, data

    def _elements(self, value: Any, depth: int) -> tuple[str, bool]:
        """The body of :meth:`_container`."""
        kind = _kind(type(value))
        if isinstance(value, set | frozenset):
            parts = [self.describe(item, depth + 1) for item in list(value)]
            text = kind + "{" + ", ".join(sorted(t for t, _ in parts)) + "}"
            return self._extra(value, text, all(d for _, d in parts), depth)
        if isinstance(value, dict | types.MappingProxyType):
            pairs = [(self.describe(k, depth + 1), self.describe(v, depth + 1)) for k, v in list(value.items())]
            text = kind + "{" + ", ".join(f"{k}: {v}" for (k, _), (v, _) in pairs) + "}"  # In order: it may matter.
            data = all(kd and vd for (_, kd), (_, vd) in pairs)
            if isinstance(value, collections.defaultdict) and value.default_factory is not None:
                factory, fdata = self.describe(value.default_factory, depth + 1)
                text, data = f"{text}(default={factory})", data and fdata
            return self._extra(value, text, data, depth)
        parts = [self.describe(item, depth + 1) for item in list(value)]
        text = kind + "[" + ", ".join(t for t, _ in parts) + "]"
        if isinstance(value, collections.deque) and value.maxlen is not None:
            text += f"(maxlen={value.maxlen})"
        return self._extra(value, text, all(d for _, d in parts), depth)

    def _partial(self, value: partial[Any], depth: int) -> tuple[str, bool]:
        """A partial: its function and the arguments it binds."""
        func = self.describe(value.func, depth + 1)
        args = [self.held(arg, depth + 1) for arg in value.args]
        keywords = [(key, self.held(item, depth + 1)) for key, item in sorted(value.keywords.items())]
        bound = [t for t, _ in args] + [f"{key}={t}" for key, (t, _) in keywords]
        data = func[1] and all(d for _, d in args) and all(d for _, (_, d) in keywords)
        return f"partial({', '.join([func[0], *bound])})", data

    def _type(self, cls: type, depth: int) -> str:
        """A class: by name; one made by a factory (``<locals>``), with its own class attributes."""
        if "<locals>" in (getattr(cls, "__qualname__", None) or ""):
            return self._hop(cls, "class", depth)[0]
        return _kind(cls)

    def _hop(self, value: Any, kind: str, depth: int) -> tuple[str, bool]:
        """The reading of a value this one holds: remembered, or left to be read first (inline: read now)."""
        key = (id(value), kind)
        if key in self.stack:  # Still being read, further out: a reference back to it.
            self.cycles.add(key)
            return f"<cycle {_kind(type(value))}>", True
        local = self.local.get(key)
        if local is not None:
            self.cycles |= local.cycles
            return local.text, local.data
        known = None if key in self.ignore else _recall(value, kind)
        if known is not None:
            return known
        if not self.inline:
            self.missing.append((value, kind))
            return "", True
        if id(value) in self.active:
            return f"<cycle {_kind(type(value))}>", True
        self.active.add(id(value))
        try:
            return self.run(value, kind, depth + 1)
        finally:
            self.active.discard(id(value))

    def _callable(self, fn: Any) -> tuple[str, bool]:
        """What configures a callable, one line per source: partials' arguments, then the function or object."""
        parts: list[str] = []
        while issubclass(type(fn), partial):
            args = [self.held(arg, 1)[0] for arg in fn.args]
            args += [f"{key}={self.held(item, 1)[0]}" for key, item in sorted(fn.keywords.items())]
            parts.append(f"partial({', '.join(args)})")
            fn = fn.func
        if _is_function(fn):
            text, _ = self._hop(fn, "function", 0)
            if text and text != _qualified(fn):  # A plain function: nothing beyond its code configures it.
                parts.append(text)
        elif isinstance(fn, type):
            if "<locals>" in (getattr(fn, "__qualname__", None) or ""):
                parts.append("cls=" + self._type(fn, 0))
        else:
            parts.append("self=" + self._hop(fn, "source", 0)[0])  # A callable object: its state configures it.
        return "\n".join(parts), True

    def _function(self, fn: Any, depth: int) -> tuple[str, bool]:
        """A function or method: its name, plus what configures it."""
        parts: list[tuple[str, bool]] = []
        owner = _attribute(fn, "__self__")
        if isinstance(owner, type):
            parts.append((f"cls={self._type(owner, depth)}", True))  # A classmethod: its class configures it.
        elif owner is not None and not isinstance(owner, types.ModuleType):
            text, data = self._hop(owner, "source", depth) if _category(owner) == "object" else self.held(owner, depth + 1)
            parts.append((f"self={text}", data))
        func = _attribute(fn, "__func__") or fn
        if func is not fn and not _is_function(func):  # A method made of a callable object.
            text, data = self.held(func, depth + 1)
            parts.append((f"func={text}", data))
        code = _attribute(func, "__code__")
        if isinstance(code, types.CodeType):
            identity = _identity(func, code)
            if identity is not None:
                parts.append((identity, True))
            if _is_singledispatch(fn, code):  # Its closure holds a dispatch cache: its registry configures it.
                registry = [(self._type(cls, depth), self.describe(impl, depth + 1)) for cls, impl in fn.registry.items()]
                text = ", ".join(f"{cls}: {t}" for cls, (t, _) in sorted(registry))
                parts.append((f"registry={{{text}}}", all(d for _, (_, d) in registry)))
            else:
                cells = _attribute(func, "__closure__") or ()
                if cells:
                    described = [self.held(_contents(cell), depth + 1) for cell in cells]
                    parts.append(("closure=[" + ", ".join(t for t, _ in described) + "]", all(d for _, d in described)))
            defaults = _defaults(func, code)
            if defaults:
                values = [(label, *self.held(value, depth + 1)) for label, value in defaults]
                parts.append(("defaults=[" + ", ".join(label + t for label, t, _ in values) + "]", all(d for _, _, d in values)))
        wrapped = _attribute(fn, "__wrapped__")
        if wrapped is not None and wrapped is not fn:
            text, data = self.describe(wrapped, depth + 1)
            parts.append((f"wraps={text}", data))
        name = _qualified(fn)
        if not parts:
            return name, True
        return f"{name}({'; '.join(t for t, _ in parts)})", all(d for _, d in parts)

    def _class(self, cls: type, depth: int) -> tuple[str, bool]:
        """A class a factory made: its name and its own class attributes (what the factory set)."""
        attrs = {key: value for key, value in vars(cls).items() if not (key.startswith("__") and key.endswith("__"))}
        text, data = self._attributes(attrs, depth)
        return f"{_kind(cls)}{{{text}}}", data

    def _object(self, value: Any, top: bool, depth: int) -> tuple[str, bool]:
        """An object: by its attributes (a library one only when they are plain data, or when *top*), else as it pickles."""
        cls = type(value)
        own = not _is_library(cls.__module__)
        opened = top or own
        kind = self._type(cls, depth)
        if own and isinstance(value, _resources()):  # The caller's subclass of a resource: what it adds, not the base's.
            text, _ = self._attributes({k: v for k, v in _attrs(value).items() if not k.startswith("_")}, depth)
            return f"{kind}({text})", True
        state = _state(value, own)
        if isinstance(state, dict) and state:
            derived = _derived(cls)
            if derived:
                state = {key: item for key, item in state.items() if key not in derived}
        if state is not _NO_STATE:
            if isinstance(state, dict) and all(isinstance(key, str) for key in state):
                text, data = self._attributes(state, depth)
            else:
                text, data = self.held(state, depth + 1)
            if opened:
                return f"{kind}({text})", data
            # A library object that holds a resource anywhere inside is a resource itself: it counts by type.
            return (f"{kind}({text})", True) if data else (f"<{kind}>", False)
        reduced = _reduced(value)
        if reduced is not _NO_STATE:
            text, data = self.describe(reduced, depth + 1)
            if data:
                return f"{kind}{text}", True
        if _stateless(value):  # A sentinel, or a helper with nothing to hold.
            return f"<{kind}>", True
        try:
            text = repr(value)
        except Exception:
            return f"<{kind}>", False
        return (f"<{kind}>", False) if _ADDRESS.search(text) else (text, True)


# What each value read so far was read as, by id and kind of reading: a weak reference to it, or (for one that
# cannot be weakly referenced) the value itself, kept while in use (see _remember).
_memo: dict[tuple[int, str], tuple[weakref.ref[Any], str, bool]] = {}
_kept: collections.OrderedDict[tuple[int, str], tuple[Any, str, bool]] = collections.OrderedDict()
_memo_lock = threading.Lock()
_memo_sweep_at = 256
_memo_added = 0  # Readings remembered since the last sweep: a new value often takes a dead one's id, and its entry.
_kept_sweep_at = 64


def _counts(entries: Iterable[tuple[Any, tuple[Any, str, bool]]]) -> list[int]:
    """The reference count of each kept value (one place, so that the count of an otherwise unused one is known)."""
    return [sys.getrefcount(value) for _, (value, _, _) in entries]


# The reference count, as _counts() sees it, of a kept value that nothing else uses.
_ALONE = _counts(collections.OrderedDict({0: (object(), "", True)}).items())[0] if hasattr(sys, "getrefcount") else -1


def _recall(value: Any, kind: str) -> tuple[str, bool] | None:
    """The remembered reading of *value* as *kind*, if any."""
    key = (id(value), kind)
    with _memo_lock:
        entry = _memo.get(key)
        if entry is not None and entry[0]() is value:
            return entry[1], entry[2]
        kept = _kept.get(key)
        if kept is not None and kept[0] is value:
            _kept.move_to_end(key)
            return kept[1], kept[2]
    return None


def _remember(value: Any, kind: str, text: str, data: bool) -> None:
    """Remember a reading for as long as *value* lives; the first reading made of a value is the one kept."""
    global _memo_sweep_at, _memo_added, _kept_sweep_at
    key = (id(value), kind)
    try:
        ref = weakref.ref(value)
    except TypeError:
        ref = None
    with _memo_lock:
        entry = _memo.get(key)
        if entry is not None and entry[0]() is value:
            return
        kept = _kept.get(key)
        if kept is not None and kept[0] is value:
            return
        if ref is not None:
            _memo_added += 1
            if len(_memo) >= _memo_sweep_at or _memo_added >= 1024:
                for stale in [k for k, (r, _, _) in _memo.items() if r() is None]:
                    del _memo[stale]
                _memo_sweep_at, _memo_added = max(256, 2 * len(_memo)), 0
            _memo[key] = (ref, text, data)
            return
        _kept[key] = (value, text, data)
        _kept.move_to_end(key)
        if len(_kept) >= _kept_sweep_at:
            if _ALONE > 0:  # Let go of values that only this memo still holds: their owner is done with them.
                entries = list(_kept.items())
                for (k, _), count in zip(entries, _counts(entries), strict=True):
                    if count <= _ALONE:
                        del _kept[k]
            _kept_sweep_at = max(64, 2 * len(_kept))
        while len(_kept) > _KEEP:
            _kept.popitem(last=False)


def _compact(text: str) -> str:
    """*text*, or a digest standing for it when it is long (so that remembered readings stay small)."""
    if len(text) <= _REMEMBER:
        return text
    return f"<{len(text)} characters, blake2b {_text_digest(text)}>"


def _read(value: Any, kind: str, ignore: frozenset[tuple[int, str]] = frozenset()) -> tuple[str, bool]:
    """The reading of *value* as *kind*: remembered, or made now, after reading whatever it holds.

    The values a reading needs are read first, each once, in a loop with an
    explicit stack (so a long chain of objects does not recurse).  A reading
    that refers back to a value still being read (a cycle) is kept only for
    this reading: what is remembered is each value read as if on its own.
    When a value that refers back to itself through others is remembered, so
    is each of those others, read on its own at the same moment (*ignore*
    keeps their readings in this cycle from standing in for one another): a
    cycle reads the same whichever of its values comes first.
    """
    known = None if (id(value), kind) in ignore else _recall(value, kind)
    if known is not None:
        return known
    stack: dict[tuple[int, str], tuple[Any, str]] = {(id(value), kind): (value, kind)}
    local: dict[tuple[int, str], _Local] = {}
    rounds: dict[tuple[int, str], int] = {}
    while stack:
        key, (current, current_kind) = next(reversed(stack.items()))
        if key in local or (key not in ignore and _recall(current, current_kind) is not None):
            del stack[key]
            continue
        # A value whose state is made afresh each time it is asked (a __getstate__ that copies) never finds what it
        # holds read already: after two rounds, read what it holds right away.
        describer = _Describer(stack, local, ignore, inline=rounds.get(key, 0) >= 2)
        try:
            text, data = describer.run(current, current_kind)
        except (_TooLarge, RecursionError):
            (text, data), describer.missing, describer.cycles = _large(current), [], set()
        except Exception:  # A value that will not be read: count it by type rather than fail the submission.
            logger.debug("checkpoint: could not read a %s; it counts by its type", _kind(type(current)), exc_info=True)
            (text, data), describer.missing, describer.cycles = (f"<{_kind(type(current))}>", False), [], set()
        if describer.missing:
            rounds[key] = rounds.get(key, 0) + 1
            for child, child_kind in describer.missing:
                stack.setdefault((id(child), child_kind), (child, child_kind))
            continue
        text = _compact(text)
        cycles = describer.cycles - {key}
        if cycles or key in ignore:
            local[key] = _Local(text, data, frozenset(cycles), current, current_kind)
        else:
            _remember(current, current_kind, text, data)
            if key in describer.cycles:  # It refers back to itself through others: read each of them on its own, now.
                group = frozenset({key, *(k for k, entry in local.items() if key in entry.cycles)}) | ignore
                for member in group - {key} - ignore:
                    entry = local[member]
                    if _recall(entry.value, entry.kind) is None:
                        _read(entry.value, entry.kind, group - {member})
        del stack[key]
    known = None if (id(value), kind) in ignore else _recall(value, kind)
    if known is not None:
        return known
    entry = local[(id(value), kind)]
    return entry.text, entry.data


def _users(fn: Any) -> frozenset[str]:
    """The top-level packages of a callable's own code: never library code, even when installed as a package."""
    names: set[str] = set()
    while issubclass(type(fn), partial):
        fn = fn.func
    owner = _attribute(fn, "__self__")
    for obj in (fn, _attribute(fn, "__func__"), owner if isinstance(owner, type) else type(owner) if owner is not None else None):
        module = _attribute(obj, "__module__") if obj is not None else None
        if isinstance(module, str) and _source_of(module) == "installed":
            names.add(module.partition(".")[0])
    if not _is_function(fn) and not isinstance(fn, type):
        module = type(fn).__module__
        if _source_of(module) == "installed":
            names.add(module.partition(".")[0])
    return frozenset(names)


def describe(fn: Any) -> list[str]:
    """What configures *fn* beyond its code, one line per source; empty for a plain function or class.

    Each value is read the first time it is described, and that reading
    stands for as long as the value lives (see the module docstring).
    """
    previous = getattr(_context, "users", None)
    _context.users = _users(fn)
    try:
        text, _ = _read(fn, "callable")
    finally:
        _context.users = previous
    return text.split("\n") if text else []


def configuration(fn: Any) -> str | None:
    """A digest of what configures *fn* beyond its code (see the module docstring), or ``None`` if nothing does."""
    try:
        parts = describe(fn)
    except Exception:  # A callable that will not be read (a broken proxy): it counts by its type, which is said.
        logger.warning(
            "checkpoint: could not read how a %s is configured, so it shares its results with any other one; "
            "pass namespace= to keep it apart",
            _kind(type(fn)),
            exc_info=True,
        )
        parts = [f"<unreadable {_kind(type(fn))}>"]
    return _text_digest("\n".join(parts)) if parts else None
