"""Checkpoints tell apart callables that share their code but are configured differently.

Under a default namespace each result is tied to the callable that produced it:
its code (``module.qualname``) and, through :mod:`osiiso._fingerprint`, its
configuration.  These tests pin that two differently configured callables never
restore each other's results, that a callable configured the same way after a
restart still resumes, and that resources do not get in the way.
"""

from __future__ import annotations

import collections
import datetime
import enum
import functools
import gc
import io
import logging
import os
import socket
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import InitVar, dataclass
from functools import partial
from pathlib import Path

import pytest

from osiiso import Checkpoint, ThreadQueue, tmap
from osiiso._fingerprint import configuration, describe
from osiiso.core import _origin


class Client:
    """A configured object whose bound method is fanned out."""

    def __init__(self, env, *, settings=None):
        self.env = env
        self.settings = settings
        self.lock = threading.Lock()  # Resources: they must count by type only.
        self.ready = threading.Event()
        self.calls = []

    def fetch(self, item):
        self.calls.append(item)
        return f"{self.env}:{item}"


class Settings:
    """A plain configuration object (no custom repr, no dataclass)."""

    def __init__(self, region, retries=3):
        self.region = region
        self.retries = retries


class Pool:
    """A resource: it holds a lock and a thread, so it counts by its type alone."""

    def __init__(self, size):
        self.size = size
        self.lock = threading.RLock()
        self.worker = threading.Thread(target=print)


class Scaler:
    """A callable object configured by its attribute."""

    def __init__(self, factor):
        self.factor = factor

    def __call__(self, x):
        return x * self.factor


class Stamped:
    """Configuration that changes from run to run: a timestamp taken at construction."""

    def __init__(self, env):
        self.env = env
        self.created = time.time_ns()

    def fetch(self, item):
        return f"{self.env}:{item}"


class StampedButPickled(Stamped):
    """The same, but its ``__getstate__`` (as for pickling) leaves the timestamp out."""

    def __getstate__(self):
        return {"env": self.env}


@dataclass(frozen=True)
class Config:
    region: str
    fields: frozenset


def make_scaler(factor):
    def scale(x):
        return x * factor

    return scale


def scale(factor, x):
    return x * factor


def run_map(cp, fn, items, **kwargs):
    """Fan *fn* out over *items* with a checkpoint; returns the values and how many attempts each took."""
    with ThreadQueue(workers=2) as q:
        group = q.group(fn, items, checkpoint=cp, **kwargs)
        q.run()
    return group.values(), [h.attempts for h in group.handles]


def script_env(**extra):
    """The environment for a child Python that imports osiiso from this checkout, plus *extra*."""
    src = str(Path(__file__).resolve().parents[1] / "src")
    return {**os.environ, "PYTHONPATH": os.pathsep.join([src, os.environ.get("PYTHONPATH", "")]), **extra}


def run_script(script, *args, **env):
    """Run *script* in a child Python, with *env* added to its environment; returns what it printed."""
    command = [sys.executable, str(script), *args]
    return subprocess.run(command, env=script_env(**env), capture_output=True, text=True, check=True, timeout=60).stdout


@pytest.fixture
def cp(tmp_path):
    with Checkpoint(tmp_path / "run.sqlite") as store:
        yield store


class TestDifferentConfigurationsStayApart:
    def test_bound_methods_of_two_objects(self, cp, caplog):
        prod, staging = Client("prod"), Client("staging")
        assert run_map(cp, prod.fetch, [1, 2]) == (("prod:1", "prod:2"), [1, 1])
        with caplog.at_level(logging.WARNING, logger="osiiso"):
            values, attempts = run_map(cp, staging.fetch, [1, 2])
        assert values == ("staging:1", "staging:2")  # They used to be restored from prod's results.
        assert attempts == [1, 1]
        assert any("configured differently" in record.getMessage() for record in caplog.records)

    def test_callable_objects(self, cp):
        assert run_map(cp, Scaler(2), [1, 2])[0] == (2, 4)
        assert run_map(cp, Scaler(3), [1, 2])[0] == (3, 6)

    def test_closures_from_one_factory(self, cp):
        assert run_map(cp, make_scaler(2), [1, 2])[0] == (2, 4)
        assert run_map(cp, make_scaler(3), [1, 2])[0] == (3, 6)

    def test_partials_of_one_function(self, cp):
        assert run_map(cp, partial(scale, 2), [1, 2])[0] == (2, 4)
        assert run_map(cp, partial(scale, 3), [1, 2])[0] == (3, 6)

    def test_configuration_nested_in_a_plain_object(self, cp):
        eu, us = Client("prod", settings=Settings("eu")), Client("prod", settings=Settings("us"))
        assert _origin(eu.fetch) != _origin(us.fetch)
        run_map(cp, eu.fetch, [1])
        assert run_map(cp, us.fetch, [1])[1] == [1]  # Ran: the regions differ.

    def test_configuration_in_a_dataclass_and_a_buffer(self):
        a = Client("prod", settings=Config("eu", frozenset({"id"})))
        b = Client("prod", settings=Config("eu", frozenset({"id", "name"})))
        assert _origin(a.fetch) != _origin(b.fetch)
        assert configuration(partial(scale, b"abc")) != configuration(partial(scale, b"abd"))
        assert configuration(partial(scale, bytearray(b"x" * 100_000))) != configuration(partial(scale, bytearray(b"y" * 100_000)))


class TestTheSameConfigurationResumes:
    def test_a_new_object_configured_the_same_way(self, cp):
        run_map(cp, Client("prod", settings=Settings("eu")).fetch, [1, 2])
        again = Client("prod", settings=Settings("eu"))  # As a restarted process would build it.
        assert run_map(cp, again.fetch, [1, 2]) == (("prod:1", "prod:2"), [0, 0])
        assert again.calls == []

    def test_callable_objects_closures_and_partials(self, cp):
        for build in (lambda: Scaler(2), lambda: make_scaler(2), lambda: partial(scale, 2)):
            run_map(cp, build(), [5])
            assert run_map(cp, build(), [5]) == ((10,), [0])
            cp.clear()

    def test_state_gained_while_running_does_not_stop_a_retry(self, cp):
        client = Client("prod")
        assert run_map(cp, client.fetch, [1, 2])[1] == [1, 1]
        client.calls.append("noise")  # The object changed as it ran (a log, a cache, a counter) ...
        client.hits = 2
        assert run_map(cp, client.fetch, [1, 2, 3]) == (("prod:1", "prod:2", "prod:3"), [0, 0, 1])  # ... yet it resumes.

    def test_a_closure_that_records_its_calls_resumes(self, cp):
        calls = []

        def fetch(item):
            calls.append(item)
            return item * 2

        assert tmap(fetch, [1, 2], checkpoint=cp) == (2, 4)
        assert tmap(fetch, [1, 2], checkpoint=cp) == (2, 4)
        assert calls == [1, 2]

    def test_resources_count_by_type_only(self, cp):
        # Each Client holds a fresh lock and event, and here a Pool holding a lock and a thread: none may block a resume.
        run_map(cp, Client("prod", settings=Pool(4)).fetch, [1])
        assert run_map(cp, Client("prod", settings=Pool(4)).fetch, [1])[1] == [0]

    def test_your_own_object_holding_resources_still_counts_by_its_settings(self):
        # Pool is the caller's own class: its lock and thread count by type, its size by value.
        assert _origin(Client("prod", settings=Pool(4)).fetch) != _origin(Client("prod", settings=Pool(8)).fetch)
        assert _origin(Client("prod", settings=Pool(4)).fetch) == _origin(Client("prod", settings=Pool(4)).fetch)

    def test_a_library_resource_counts_by_type_only(self):
        with ThreadPoolExecutor(2) as small, ThreadPoolExecutor(8) as large:
            assert _origin(Client("prod", settings=small).fetch) == _origin(Client("prod", settings=large).fetch)
        first, second = socket.socket(), socket.socket()  # Their reprs differ (file descriptors); they must not.
        try:
            assert _origin(Client("prod", settings=first).fetch) == _origin(Client("prod", settings=second).fetch)
        finally:
            first.close()
            second.close()

    def test_the_same_in_every_process(self, tmp_path):
        script = tmp_path / "origin.py"
        script.write_text(
            "from dataclasses import dataclass\n"
            "from functools import partial\n"
            "from osiiso.core import _origin\n"
            "@dataclass(frozen=True)\n"
            "class Config:\n"
            "    fields: frozenset\n"
            "class Client:\n"
            "    def __init__(self):\n"
            "        self.config = Config(frozenset({'name', 'email', 'id', 'phone', 'zip', 'city'}))\n"
            "        self.tags = {'b', 'a', 'c', 'd', 'e', 'f'}\n"
            "        self.options = {'x': {'y', 'z', 'w'}, 'v': [1, (2, 3)]}\n"
            "    def fetch(self, item):\n"
            "        return item\n"
            "def job(*args, **kwargs):\n"
            "    return args\n"
            "print(_origin(Client().fetch))\n"
            "print(_origin(partial(job, {'q', 'r', 's', 't'}, mode=frozenset({'u', 'v', 'w'}))))\n",
            encoding="utf-8",
        )
        seen = {run_script(script, PYTHONHASHSEED=seed) for seed in ("1", "2", "3")}
        assert len(seen) == 1, seen


class TestConfigurationsSideBySide:
    def test_each_configuration_keeps_its_own_progress(self, cp):
        prod, staging = Client("prod"), Client("staging")
        assert run_map(cp, prod.fetch, [1, 2, 3])[1] == [1, 1, 1]
        assert run_map(cp, staging.fetch, [1, 2, 3, 4])[1] == [1, 1, 1, 1]  # Its own results, beside prod's.
        assert run_map(cp, Client("prod").fetch, [1, 2, 3, 4]) == (("prod:1", "prod:2", "prod:3", "prod:4"), [0, 0, 0, 1])
        assert run_map(cp, Client("staging").fetch, [1, 2, 3, 4])[1] == [0, 0, 0, 0]
        assert cp.count("fetch") == 8  # One completion per input and per configuration.

    def test_the_public_lookup_prefers_results_of_unknown_origin_then_the_latest(self, cp):
        run_map(cp, Client("prod").fetch, [1])
        run_map(cp, Client("staging").fetch, [1])
        assert cp.lookup("fetch", ["1"])["1"].value == "staging:1"  # The latest of the two.
        cp.record("fetch", "1", "manual")  # Recorded by hand: its origin is unknown.
        assert cp.lookup("fetch", ["1"])["1"].value == "manual"
        assert run_map(cp, Client("prod").fetch, [1])[0] == ("manual",)  # Later than its own: a correction by hand wins.

    def test_the_public_lookup_takes_the_latest_of_several_configurations(self, cp):
        insert = "INSERT INTO completions (namespace, key, origin, value, encoding, name, recorded_at) VALUES (?,?,?,?,?,?,?)"
        cp._db.execute(insert, ("fetch", "1", "app.fetch#a", '"older"', "json", "fetch", 1.0))
        cp._db.execute(insert, ("fetch", "1", "app.fetch#b", '"newer"', "json", "fetch", 2.0))  # Later in key order too.
        assert cp.lookup("fetch", ["1"])["1"].value == "newer"

    @pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root can write a read-only file")
    def test_a_read_only_store_of_the_earlier_layout_still_resumes(self, tmp_path):
        path = tmp_path / "earlier.sqlite"
        db = sqlite3.connect(path)
        db.execute("PRAGMA journal_mode=WAL")  # As every store osiiso writes.
        db.executescript(
            "CREATE TABLE completions (namespace TEXT NOT NULL, key TEXT NOT NULL, value BLOB, encoding TEXT NOT NULL, "
            "name TEXT, recorded_at REAL NOT NULL, PRIMARY KEY (namespace, key)) WITHOUT ROWID;"
            "INSERT INTO completions VALUES ('scale', '[2,1]', '2', 'json', 'scale', 0.0);"
        )
        db.commit()
        db.close()
        os.chmod(path, stat.S_IREAD)
        try:
            with Checkpoint(path) as cp:  # The new result cannot be written: it is logged, and runs again next time.
                assert run_map(cp, scale, [(2, 1), (2, 3)]) == ((2, 6), [0, 1])
        finally:
            os.chmod(path, stat.S_IREAD | stat.S_IWRITE)
        db = sqlite3.connect(path)
        key_columns = {row[1] for row in db.execute("PRAGMA table_info(completions)") if row[5]}
        db.close()
        assert key_columns == {"namespace", "key"}  # Used as it is: not upgraded.

    def test_a_store_of_the_earlier_layout_is_upgraded_in_place(self, tmp_path):
        import sqlite3

        path = tmp_path / "earlier.sqlite"
        db = sqlite3.connect(path)
        db.executescript(
            "CREATE TABLE completions (namespace TEXT NOT NULL, key TEXT NOT NULL, value BLOB, encoding TEXT NOT NULL, "
            "name TEXT, recorded_at REAL NOT NULL, origin TEXT, PRIMARY KEY (namespace, key));"
            f"INSERT INTO completions VALUES ('fetch', '1', '\"prod:1\"', 'json', 'fetch', 0.0, '{_origin(Client('prod').fetch)}');"
            "INSERT INTO completions VALUES ('fetch', '2', '\"old:2\"', 'json', 'fetch', 0.0, NULL);"
        )
        db.commit()
        db.close()
        with Checkpoint(path) as cp:
            assert run_map(cp, Client("prod").fetch, [1, 2]) == (("prod:1", "old:2"), [0, 0])
            assert run_map(cp, Client("staging").fetch, [1]) == (("staging:1",), [1])
            assert cp.count("fetch") == 3

    def test_two_processes_opening_an_earlier_store_together(self, tmp_path):
        import sqlite3

        path = tmp_path / "shared.sqlite"
        db = sqlite3.connect(path)
        db.executescript(
            "CREATE TABLE completions (namespace TEXT NOT NULL, key TEXT NOT NULL, value BLOB, encoding TEXT NOT NULL, "
            "name TEXT, recorded_at REAL NOT NULL, PRIMARY KEY (namespace, key)) WITHOUT ROWID;"
            + "".join(f"INSERT INTO completions VALUES ('n', '{i}', '{i}', 'json', 'n', 0.0);" for i in range(2000))
        )
        db.commit()
        db.close()
        script = tmp_path / "open.py"
        script.write_text(
            "import sys\nfrom osiiso import Checkpoint\nwith Checkpoint(sys.argv[1]) as cp:\n    print(cp.count('n'))\n", encoding="utf-8"
        )
        command = [sys.executable, str(script), str(path)]
        procs = [subprocess.Popen(command, env=script_env(), stdout=subprocess.PIPE, text=True) for _ in range(4)]
        outputs = [p.communicate(timeout=60)[0].strip() for p in procs]
        assert outputs == ["2000"] * 4
        assert all(p.returncode == 0 for p in procs)


class TestEscapeHatches:
    def test_an_explicit_namespace_shares_results_across_configurations(self, cp):
        run_map(cp, Client("prod").fetch, [1], namespace="fetch")
        assert run_map(cp, Client("staging").fetch, [1], namespace="fetch") == (("prod:1",), [0])  # As asked.

    def test_changing_configuration_reruns_and_says_why(self, cp, caplog):
        run_map(cp, Stamped("prod").fetch, [1])
        with caplog.at_level(logging.WARNING, logger="osiiso"):
            assert run_map(cp, Stamped("prod").fetch, [1])[1] == [1]  # A new timestamp: not the same configuration.
        assert any("configured differently" in r.getMessage() and "namespace=" in r.getMessage() for r in caplog.records)

    def test_getstate_leaves_transient_attributes_out(self, cp):
        run_map(cp, StampedButPickled("prod").fetch, [1])
        assert run_map(cp, StampedButPickled("prod").fetch, [1])[1] == [0]


class TestDescriptions:
    def test_a_plain_function_has_no_configuration(self):
        assert configuration(scale) is None
        assert describe(scale) == []
        assert _origin(scale) == f"{__name__}.scale"

    def test_what_is_compared(self):
        lines = describe(Client("prod", settings=Settings("eu")).fetch)
        assert len(lines) == 1
        line = lines[0]
        assert "env='prod'" in line and "region='eu'" in line
        assert "lock=<_thread.lock>" in line and "ready=<threading.Event>" in line  # Resources by type.

    def test_a_large_attribute_is_digested_quickly_and_faithfully(self):
        start = time.perf_counter()
        a = _origin(Client("prod", settings=list(range(1_000_000))).fetch)
        assert time.perf_counter() - start < 10
        assert "pickled#" in describe(Client("prod", settings=list(range(1_000_000))).fetch)[0]
        b = _origin(Client("prod", settings=[*range(999_999), -1]).fetch)  # Differs only in its last item.
        assert a != b

    def test_classes_and_builtins_are_their_own_identity(self):
        assert configuration(Client) is None  # A class: its code is its identity.
        assert configuration(len) is None  # A builtin bound to its module.
        assert configuration({"a": 1}.get) != configuration({"a": 2}.get)  # A builtin bound to data.

    def test_rows_without_an_origin_still_resume(self, cp):
        # A 1.1 store: completions carry no origin, so the configuration cannot be checked; they are restored.
        prod = Client("prod")
        cp.record("fetch", "1", "prod:1")
        assert run_map(cp, prod.fetch, [1]) == (("prod:1",), [0])

    def test_shortcuts_check_the_configuration_too(self, cp):
        assert tmap(Scaler(2), [1], checkpoint=cp) == (2,)
        assert tmap(Scaler(3), [1], checkpoint=cp) == (3,)


class Slotted:
    __slots__ = ("env", "__token")

    def __init__(self, env, token):
        self.env = env
        self.__token = token

    def fetch(self, item):
        return item


class Unpicklable:
    def __init__(self, env):
        self.env = env

    def __getstate__(self):
        raise TypeError("not picklable")

    def fetch(self, item):
        return item


class TupleState:
    def __init__(self, env):
        self.env = env

    def __getstate__(self):
        return ("v1", self.env)

    def fetch(self, item):
        return item


class Color(enum.Enum):
    RED = 1
    CRIMSON = 1  # An alias: the same member as RED.
    BLUE = 2


class TestDescriberDetails:
    def test_slots_including_name_mangled_ones(self):
        assert configuration(Slotted("prod", 1).fetch) != configuration(Slotted("staging", 1).fetch)
        assert configuration(Slotted("prod", 1).fetch) != configuration(Slotted("prod", 2).fetch)

    def test_an_object_that_refuses_pickling_is_still_read(self):
        assert configuration(Unpicklable("prod").fetch) != configuration(Unpicklable("staging").fetch)

    def test_a_state_that_is_not_a_dict(self):
        assert configuration(TupleState("prod").fetch) != configuration(TupleState("staging").fetch)
        assert configuration(TupleState("prod").fetch) == configuration(TupleState("prod").fetch)

    def test_values_described_by_identity(self):
        assert configuration(partial(scale, Color.RED)) == configuration(partial(scale, Color.CRIMSON))
        assert configuration(partial(scale, Color.RED)) != configuration(partial(scale, Color.BLUE))
        assert configuration(partial(scale, int)) != configuration(partial(scale, float))  # Classes by name.
        assert configuration(partial(scale, scale)) != configuration(partial(scale, make_scaler))  # Functions too.
        assert configuration(partial(scale, os)) != configuration(partial(scale, sys))  # And modules.
        assert configuration(partial(scale, partial(int, base=2))) != configuration(partial(scale, partial(int, base=8)))

    def test_a_buffer_that_is_not_contiguous(self):
        data = bytes(range(100))
        every_other, every_third = memoryview(data)[::2], memoryview(data)[::3]
        assert configuration(partial(scale, every_other)) != configuration(partial(scale, every_third))
        assert configuration(partial(scale, every_other)) == configuration(partial(scale, memoryview(data)[::2]))

    def test_nesting_beyond_the_limit_still_counts(self):
        def nested(leaf):
            deep: list[object] = [leaf]
            for _ in range(40):  # Deeper than descriptions go: the rest counts by a digest of its content.
                deep = [deep]
            return deep

        assert "pickled#" in describe(partial(scale, nested("bottom")))[0]
        assert configuration(partial(scale, nested("bottom"))) == configuration(partial(scale, nested("bottom")))
        assert configuration(partial(scale, nested("bottom"))) != configuration(partial(scale, nested("top")))

    def test_a_dict_is_read_once_like_an_object(self):
        table = {"a": 1}
        before = configuration(table.get)
        table["a"] = 2  # Changed in place after its first use (a cache filling up, say): not another configuration.
        assert configuration(table.get) == before
        assert configuration({"a": 2}.get) != before  # Another dict is read afresh.

    def test_the_memo_forgets_objects_that_are_gone(self):
        from osiiso import _fingerprint

        for i in range(3000):
            configuration(Scaler(i))
        gc.collect()
        configuration(Scaler(-1))  # Inserting sweeps once the memo has grown.
        assert len(_fingerprint._memo) < 1000


# -- Configuration carried by functions, wrappers, classes, and containers -----------------------------------


class Pipeline:
    def __init__(self, transform):
        self.transform = transform

    def run(self, x):
        return self.transform(x)


class Multiplier:
    def __init__(self, factor):
        self.factor = factor

    def apply(self, x):
        return x * self.factor


class Base:
    factor = 1

    @classmethod
    def scale(cls, x):
        return x * cls.factor


class Double(Base):
    factor = 2


class Triple(Base):
    factor = 3


class Settings2:
    def __init__(self, factor):
        self.factor = factor
        self.lock = threading.Lock()
        self.log = logging.getLogger("osiiso.tests")


class Owner:
    def __init__(self, factor):
        self.config = Settings2(factor)
        self.config.owner = self  # A reference back to its owner: a cycle.

    def fetch(self, x):
        return x * self.config.factor


class Notifier:
    def __init__(self, channel):
        self.channel = channel
        self.log = logging.getLogger("osiiso.tests.notifier")

    def send(self, x):
        return f"{self.channel}:{x}"


class Relay:
    def __init__(self, factor):
        self.factor = factor
        self.callback = self.handle  # Its own bound method: a cycle that runs through a method.

    def handle(self, x):
        return x * self.factor


class Loose:
    """Attributes set in whatever order the caller chooses."""

    def __init__(self, **attributes):
        for name, value in attributes.items():
            setattr(self, name, value)

    def fetch(self, x):
        return x


class Holder:
    def __init__(self, held):
        self.held = held

    def fetch(self, x):
        return x


class FixedOffset(datetime.tzinfo):  # No repr of its own: "<FixedOffset object at 0x...>".
    def __init__(self, hours):
        self.offset = datetime.timedelta(hours=hours)

    def utcoffset(self, dt):
        return self.offset


def stream_handler(fmt):
    handler = logging.StreamHandler(io.StringIO())  # Holds a lock and a stream: resources.
    handler.setFormatter(logging.Formatter(fmt))
    return handler


@dataclass
class Mode:
    seed: InitVar[int]

    def __post_init__(self, seed):
        self.factor = seed  # Not a field: only the instance knows it.

    def __call__(self, x):
        return x * self.factor


class Lookup(dict):
    def __init__(self, default):
        super().__init__()
        self.default = default

    def __call__(self, key):
        return self.get(key, self.default)


class Rewriter:
    def __init__(self, rules):
        self.rules = rules  # Applied in order: the order is configuration.

    def __call__(self, text):
        for old, new in self.rules.items():
            text = text.replace(old, new)
        return text


class TwoMaps:
    def __init__(self, left, right):
        self.left, self.right = left, right

    def __getstate__(self):
        return ({"x": self.left}, {"x": self.right})  # Its own state: two maps, not __dict__ and slots.

    def fetch(self, x):
        return self.left + self.right


class Perm(enum.IntFlag):
    READ = 4
    WRITE = 2


class SlotScaler:
    __slots__ = ("factor", "seen")  # No __weakref__: cannot be weakly referenced.

    def __init__(self, factor):
        self.factor = factor
        self.seen = 0

    def __call__(self, x):
        self.seen += 1
        return x * self.factor


def make_logged(factor):
    def inner(x):
        return x * factor

    @functools.wraps(inner)
    def wrapper(x):
        return inner(x)

    return wrapper


def make_cached(factor):
    @functools.cache
    def cached(x):
        return x * factor

    return cached


def make_pair(a, b):
    def both(x):
        return x * a + b

    return both


def make_defaulted(factor):
    def scaled(x, f=factor):  # Configured by a default argument, not a closure.
        return x * f

    return scaled


def make_keyword_defaulted(factor):
    def scaled(x, *, f=factor):
        return x * f

    return scaled


def make_lambda(factor):
    return lambda x, f=factor: x * f


def pick_sign(mode):
    if mode == "plus":

        def signed(x):
            return x

    else:

        def signed(x):  # The same name, and nothing captured: only the code differs.
            return -x

    return signed


def logged(fn):
    @functools.wraps(fn)
    def wrapper(x):
        return fn(x)

    return wrapper


def apply_with(fn, x):
    return fn(x)


def users_module():
    def load(x):
        return f"user-{x}"

    return load


def orders_module():
    def load(x):
        return f"order-{x}"

    return load


def tag(x, *, prefix, suffix=""):
    return f"{prefix}{x}{suffix}"


class TestFunctionsAndWrappers:
    def test_functions_held_as_attributes_carry_their_configuration(self):
        assert _origin(Pipeline(Multiplier(2).apply).run) != _origin(Pipeline(Multiplier(3).apply).run)
        assert _origin(Pipeline(make_scaler(2)).run) != _origin(Pipeline(make_scaler(3)).run)
        assert _origin(Pipeline(make_lambda(2)).run) == _origin(Pipeline(make_lambda(2)).run)
        assert _origin(Pipeline(make_lambda(2)).run) != _origin(Pipeline(make_lambda(3)).run)
        assert configuration(partial(apply_with, Multiplier(2).apply)) != configuration(partial(apply_with, Multiplier(3).apply))

    def test_decorated_and_cached_closures(self):
        assert _origin(make_logged(2)) != _origin(make_logged(3))
        assert _origin(make_cached(2)) != _origin(make_cached(3))

    def test_classmethods_of_two_subclasses(self, cp):
        assert run_map(cp, Double.scale, [5])[0] == (10,)
        assert run_map(cp, Triple.scale, [5])[0] == (15,)  # It used to be restored as 10.

    def test_every_cell_of_a_closure_counts(self):
        assert configuration(make_pair(1, 2)) != configuration(make_pair(1, 3))

    def test_partial_keywords_and_nested_partials_count(self):
        assert configuration(partial(tag, prefix="a")) != configuration(partial(tag, prefix="b"))
        assert configuration(partial(tag, prefix="a", suffix="!")) == configuration(partial(tag, suffix="!", prefix="a"))
        assert configuration(partial(apply_with, partial(scale, 2))) != configuration(partial(apply_with, partial(scale, 3)))

    def test_partials_of_two_functions_that_share_a_name(self, cp):
        assert run_map(cp, partial(users_module()), [1])[0] == ("user-1",)
        assert run_map(cp, partial(orders_module()), [1])[0] == ("order-1",)

    def test_default_arguments_of_a_function_a_factory_makes(self, cp):
        assert run_map(cp, make_defaulted(2), [5])[0] == (10,)
        assert run_map(cp, make_defaulted(3), [5])[0] == (15,)  # It used to be restored as 10.
        assert run_map(cp, make_defaulted(2), [5])[1] == [0]
        assert configuration(make_keyword_defaulted(2)) != configuration(make_keyword_defaulted(3))

    def test_defaults_of_a_module_level_function_are_part_of_its_code(self):
        assert configuration(tag) is None

    def test_alternative_definitions_in_one_factory(self, cp):
        assert run_map(cp, pick_sign("plus"), [5])[0] == (5,)
        assert run_map(cp, pick_sign("minus"), [5])[0] == (-5,)  # It used to be restored as 5.
        assert run_map(cp, pick_sign("plus"), [5])[1] == [0]
        assert describe(pick_sign("minus")) == [f"{__name__}.pick_sign.<locals>.signed(definition=1)"]

    def test_wrappers_classmethods_and_alternative_definitions_held_as_attributes(self):
        assert _origin(Pipeline(make_cached(2)).run) != _origin(Pipeline(make_cached(3)).run)
        assert _origin(Pipeline(Double.scale).run) != _origin(Pipeline(Triple.scale).run)
        assert _origin(Pipeline(pick_sign("plus")).run) != _origin(Pipeline(pick_sign("minus")).run)

    def test_a_function_reads_the_same_whichever_way_it_is_reached_first(self):
        first, second = make_scaler(2), make_scaler(2)
        configuration(first)  # Its closure read on its own first, then as the function a wrapper wraps.
        assert configuration(logged(first)) == configuration(logged(second))


class TestObjectsAndContainers:
    def test_settings_object_holding_a_lock_a_logger_and_a_cycle(self):
        assert _origin(Owner(2).fetch) != _origin(Owner(3).fetch)
        assert _origin(Owner(2).fetch) == _origin(Owner(2).fetch)

    def test_a_logger_counts_by_its_name(self):
        assert "log=logging.Logger('osiiso.tests.notifier')" in describe(Notifier("ops").send)[0]
        assert _origin(Notifier("ops").send) != _origin(Notifier("dev").send)

    def test_an_object_holding_its_own_bound_method(self):
        assert _origin(Relay(2).handle) == _origin(Relay(2).handle) != _origin(Relay(3).handle)
        assert f"<cycle {__name__}.Relay>" in describe(Relay(2).handle)[0]

    def test_the_order_attributes_were_set_in_does_not_count(self):
        assert _origin(Loose(a=1, b=2).fetch) == _origin(Loose(b=2, a=1).fetch) != _origin(Loose(a=1, b=3).fetch)

    def test_long_strings_count_by_content(self):
        assert configuration(partial(scale, "a" * 5000)) != configuration(partial(scale, "b" * 5000))
        assert configuration(partial(scale, "a" * 5000)) == configuration(partial(scale, "a" * 5000))

    def test_a_deque_counts_its_maxlen(self):
        assert configuration(partial(scale, collections.deque([1], maxlen=5))) != configuration(
            partial(scale, collections.deque([1], maxlen=10))
        )

    def test_a_library_object_holding_a_resource_counts_by_type_inside_your_object(self):
        assert "(held=<logging.StreamHandler>)" in describe(Holder(stream_handler("%(message)s")).fetch)[0]

    def test_the_object_a_method_is_bound_to_is_read_even_from_a_library(self):
        assert _origin(stream_handler("%(message)s").format) != _origin(stream_handler("%(levelname)s").format)

    def test_a_value_type_whose_repr_hides_its_content_counts_by_its_state(self):
        assert configuration(partial(scale, FixedOffset(5))) == configuration(partial(scale, FixedOffset(5)))
        assert configuration(partial(scale, FixedOffset(5))) != configuration(partial(scale, FixedOffset(-3)))

    def test_an_object_with_neither_state_nor_a_repr_counts_by_type(self):
        first, second = sqlite3.connect(":memory:"), sqlite3.connect(":memory:")
        try:
            assert _origin(Holder(first).fetch) == _origin(Holder(second).fetch)
        finally:
            first.close()
            second.close()

    def test_attributes_a_dataclass_sets_after_init(self):
        assert _origin(Mode(2)) != _origin(Mode(3))

    def test_attributes_of_a_container_subclass(self):
        assert _origin(Lookup(0)) != _origin(Lookup(-1))

    def test_defaultdict_factory(self):
        assert configuration(partial(scale, collections.defaultdict(int))) != configuration(partial(scale, collections.defaultdict(list)))

    def test_dict_order_counts(self):
        assert _origin(Rewriter({"a": "b", "b": "c"})) != _origin(Rewriter({"b": "c", "a": "b"}))

    def test_a_state_of_its_own_is_not_merged(self):
        assert _origin(TwoMaps(1, 9).fetch) != _origin(TwoMaps(2, 9).fetch)

    def test_flag_combinations_without_a_name(self):
        assert configuration(partial(scale, Perm(8))) != configuration(partial(scale, Perm(16)))
        assert configuration(partial(scale, Perm.READ | Perm.WRITE)) != configuration(partial(scale, Perm.READ))


class TestRetriesResume:
    def test_a_partial_rebuilt_around_the_same_client(self, cp):
        client = Client("prod")
        assert run_map(cp, partial(apply_with, client.fetch), [1, 2])[1] == [1, 1]
        client.calls.append("noise")  # The client changed as it ran.
        assert run_map(cp, partial(apply_with, client.fetch), [1, 2])[1] == [0, 0]  # A new partial, the same client.

    def test_a_closure_rebuilt_around_the_same_client(self, cp):
        client = Client("prod")

        def build():
            def fetch(item):
                return client.fetch(item)

            return fetch

        assert run_map(cp, build(), [1])[1] == [1]
        assert run_map(cp, build(), [1])[1] == [0]

    def test_an_object_that_cannot_be_weakly_referenced(self, cp):
        scaler = SlotScaler(2)
        assert run_map(cp, scaler, [1, 2])[1] == [1, 1]
        assert run_map(cp, scaler, [1, 2])[1] == [0, 0]  # Its counter moved; it is still the same object.


class TestStableAcrossProcesses:
    def test_values_whose_repr_would_change(self, tmp_path):
        script = tmp_path / "origins.py"
        script.write_text(
            "import collections, operator, random, weakref\n"
            "from functools import partial\n"
            "from osiiso.core import _origin\n"
            "class Target:\n"
            "    pass\n"
            "def job(*args, **kwargs):\n"
            "    return args\n"
            "dead = weakref.ref(Target())\n"
            "print(_origin(partial(job, collections.deque([{'a', 'b', 'c', 'd'}]))))\n"
            "print(_origin(partial(job, operator.methodcaller('pick', {'x', 'y', 'z', 'w'}))))\n"
            "print(_origin(partial(job, dead)))\n"
            "print(_origin(partial(job, random.Random())))\n",
            encoding="utf-8",
        )
        seen = {run_script(script, PYTHONHASHSEED=seed) for seed in ("1", "2", "3")}
        assert len(seen) == 1, seen

    def test_an_object_holding_a_logger_whatever_logging_did_first(self, tmp_path):
        script = tmp_path / "notifier.py"
        script.write_text(
            "import logging, sys\n"
            "from osiiso.core import _origin\n"
            "class Notifier:\n"
            "    def __init__(self, channel):\n"
            "        self.channel = channel\n"
            "        self.log = logging.getLogger('app.notifier')\n"
            "    def send(self, item):\n"
            "        return item\n"
            "if sys.argv[1] == 'busy':\n"
            "    logging.getLogger('app.notifier').info('resuming')  # Fills the logger's level cache.\n"
            "    logging.getLogger('app.other')  # Another logger in the process.\n"
            "elif sys.argv[1] == 'configured':\n"
            "    logging.basicConfig()  # A handler, with a lock, on the root logger.\n"
            "print(_origin(Notifier('ops').send))\n",
            encoding="utf-8",
        )
        seen = {run_script(script, mode) for mode in ("quiet", "busy", "configured")}
        assert len(seen) == 1, seen
