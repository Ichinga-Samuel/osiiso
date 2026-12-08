"""Regression tests from a review of how a checkpoint tells configured callables apart (:mod:`osiiso._fingerprint`).

Each test pins a case the review found: two callables that compute different things reading alike (so one would be
handed the other's results), the same configuration reading differently (so a retry or a restart would not resume),
a callable whose configuration could not be read at all, or the store mishandling who recorded a result.
"""

from __future__ import annotations

import argparse
import configparser
import datetime
import decimal
import functools
import gc
import hashlib
import http.client
import http.cookiejar
import importlib
import ipaddress
import logging
import os
import sqlite3
import subprocess
import sys
import threading
import time
import types
import weakref
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from osiiso import Checkpoint, ThreadQueue, _fingerprint
from osiiso._fingerprint import configuration, describe
from osiiso.core import _origin


def run_map(cp, fn, items, **kwargs):
    """Fan *fn* out over *items* with a checkpoint; returns the values and how many attempts each took."""
    with ThreadQueue(workers=2) as q:
        group = q.group(fn, items, checkpoint=cp, **kwargs)
        q.run()
    return group.values(), [h.attempts for h in group.handles]


@pytest.fixture
def cp(tmp_path):
    with Checkpoint(tmp_path / "run.sqlite") as store:
        yield store


def run_script(script, *args, **env):
    """Run *script* in a child Python that imports osiiso from this checkout; returns what it printed."""
    src = str(Path(__file__).resolve().parents[1] / "src")
    environment = {**os.environ, "PYTHONPATH": os.pathsep.join([src, os.environ.get("PYTHONPATH", "")]), **env}
    command = [sys.executable, str(script), *args]
    return subprocess.run(command, env=environment, capture_output=True, text=True, check=True, timeout=60).stdout


def twice(x):
    return x * 2


def squared(x):
    return x * x


def apply(fn, x):
    return fn(x)


class Holder:
    def __init__(self, held):
        self.held = held

    def fetch(self, x):
        return x


class Pair:
    def __init__(self, first, second):
        self.first = first
        self.second = second

    def fetch(self, x):
        return x


class Echo:
    def __init__(self, env):
        self.env = env

    def fetch(self, x):
        return f"{self.env}:{x}"


class Pipeline:
    def __init__(self, transform):
        self.transform = transform

    def run(self, x):
        return self.transform(x)


# -- Functions their names do not identify ----------------------------------------------------------------------------

TRANSFORMS = {"upper": lambda s: s.upper(), "lower": lambda s: s.lower()}
SCALERS = [lambda x, k=k: x * k for k in (2, 3)]
HANDLERS: dict[str, Any] = {}


def handler(name):
    def register(fn):
        HANDLERS[name] = fn
        return fn

    return register


@handler("upper")
def _(x):
    return x.upper()


@handler("lower")
def _(x):  # noqa: F811 - the "_" idiom: several functions under one name, each kept by a registry.
    return x.lower()


def timed(fn):  # A decorator without functools.wraps.
    def wrapper(x):
        return fn(x)

    return wrapper


@timed
def stamped(x):
    return x


def registered(factory):  # A decorator that hands back something else entirely.
    return lambda *args: factory(*args)


@registered
def make_op(kind):
    if kind == "double":

        def op(x):
            return x * 2

    else:

        def op(x):
            return x + 2

    return op


def variants(fn):
    made = []
    for factor in (2, 3):

        @functools.wraps(fn)
        def variant(x, factor=factor):  # The usual guard against late binding: a default argument.
            return fn(x) * factor

        made.append(variant)
    return made


class TestFunctionsTheirNamesDoNotIdentify:
    def test_module_level_lambdas(self, cp):
        assert run_map(cp, Pipeline(TRANSFORMS["upper"]).run, ["ab"])[0] == ("AB",)
        assert run_map(cp, Pipeline(TRANSFORMS["lower"]).run, ["ab"])[0] == ("ab",)  # It used to be restored as "AB".
        assert configuration(partial(apply, TRANSFORMS["upper"])) == configuration(partial(apply, TRANSFORMS["upper"]))

    def test_lambdas_made_in_a_comprehension_count_their_defaults(self):
        assert configuration(partial(apply, SCALERS[0])) != configuration(partial(apply, SCALERS[1]))

    def test_functions_made_by_exec(self):
        made: list[dict[str, Any]] = [{}, {}]
        exec("def transform(x):\n    return x + 1\n", made[0])
        exec("def transform(x):\n    return x - 1\n", made[1])
        assert configuration(made[0]["transform"]) != configuration(made[1]["transform"])

    def test_module_level_functions_that_share_one_name(self):
        assert configuration(HANDLERS["upper"]) != configuration(HANDLERS["lower"])

    def test_a_function_under_a_decorator_without_wraps_still_counts_by_name(self):
        assert "code=" not in describe(stamped)[0]  # So editing it does not make its results run again.

    def test_alternative_definitions_behind_a_decorator_without_wraps(self):
        assert configuration(make_op("double")) != configuration(make_op("plus"))

    def test_defaults_of_a_wrapper_that_copied_a_module_level_name(self):
        double_it, triple_it = variants(twice)
        assert configuration(double_it) != configuration(triple_it)


# -- Callables that are not functions ---------------------------------------------------------------------------------


class Memoized:
    """A class-based decorator that also binds like a method (it defines __get__)."""

    def __init__(self, func):
        self.func = func

    def __call__(self, x):
        return self.func(x)

    def __get__(self, obj, objtype=None):
        return self if obj is None else types.MethodType(self, obj)


def make_parser(sep):
    class Parser:
        SEP = sep

        @classmethod
        def parse(cls, line):
            return line.split(cls.SEP)

    return Parser


@functools.singledispatch
def dispatched(x):
    return x


@dispatched.register(str)
def dispatched_str(x):
    return x.upper()


class TestCallablesThatAreNotFunctions:
    def test_a_class_based_decorator_that_binds_like_a_method(self, cp):
        assert run_map(cp, Memoized(twice), [3])[0] == (6,)
        assert run_map(cp, Memoized(squared), [3])[0] == (9,)  # It used to be restored as 6.

    def test_classes_a_factory_makes(self):
        assert configuration(make_parser(",").parse) != configuration(make_parser("\t").parse)
        assert configuration(make_parser(",")) != configuration(make_parser("\t"))  # The class itself as the callable.


# -- The same configuration after tasks ran ---------------------------------------------------------------------------


class CachingClient:
    def __init__(self, env):
        self.env = env
        self.cache = {}

    def fetch(self, x):
        self.cache[x] = x
        return f"{self.env}:{x}"


class Report:
    def __init__(self, client):
        self.client = client

    def build(self, x):
        return f"report:{x}"


class Lister:
    def __init__(self, cache):
        self.cache = cache

    def list_page(self, page):
        self.cache[page] = [page]
        return page


class Fetcher:
    def __init__(self, cache):
        self.cache = cache

    def fetch_item(self, x):
        return x


class Lazy:
    def __init__(self, base):
        self.base = base

    @functools.cached_property
    def url(self):
        return self.base + "/v1"

    def fetch(self, x):
        return x


def enrich(x, cache):
    cache[x] = x
    return x + 1


class TestTheSameConfigurationAfterTasksRan:
    def test_a_later_stage_resumes_after_an_earlier_one_was_restored(self, cp):
        client = CachingClient("prod")
        report = Report(client)
        run_map(cp, client.fetch, [1, 2])  # Stage 1 fills client.cache ...
        run_map(cp, report.build, [1, 2])  # ... before stage 2 first reads report, which holds client.
        client = CachingClient("prod")  # A restart: everything is built afresh.
        report = Report(client)
        assert run_map(cp, client.fetch, [1, 2])[1] == [0, 0]  # Stage 1 is restored, so client.cache stays empty ...
        assert run_map(cp, report.build, [1, 2])[1] == [0, 0]  # ... and stage 2 resumes all the same.

    def test_two_objects_sharing_a_cache(self, cp):
        cache: dict[int, list[int]] = {}
        run_map(cp, Lister(cache).list_page, [1, 2])
        run_map(cp, Fetcher(cache).fetch_item, [1, 2])
        cache = {}  # A restart.
        assert run_map(cp, Lister(cache).list_page, [1, 2])[1] == [0, 0]
        assert run_map(cp, Fetcher(cache).fetch_item, [1, 2])[1] == [0, 0]

    def test_a_retry_resumes_once_a_dict_it_holds_has_filled(self, cp):
        cache: dict[int, int] = {}
        fn = partial(enrich, cache=cache)
        assert run_map(cp, fn, [1, 2])[1] == [1, 1]
        assert run_map(cp, fn, [1, 2, 3])[1] == [0, 0, 1]  # The same partial, its dict filled: it still resumes ...
        assert run_map(cp, partial(enrich, cache=cache), [1, 2, 3])[1] == [0, 0, 0]  # ... and so does a new one.

    def test_cached_properties_do_not_count(self):
        computed = Lazy("https://api")
        assert computed.url  # Computed before the first map().
        assert _origin(computed.fetch) == _origin(Lazy("https://api").fetch)
        used = ipaddress.ip_network("10.0.0.0/8")
        assert used.broadcast_address  # A library's cached property.
        assert configuration(partial(apply, used)) == configuration(partial(apply, ipaddress.ip_network("10.0.0.0/8")))

    def test_a_cookie_jar_counts_by_type(self):
        used = http.cookiejar.CookieJar()
        used._now = used._policy._now = int(time.time())  # What handling a response stamps on it.
        assert _origin(Holder(used).fetch) == _origin(Holder(http.cookiejar.CookieJar()).fetch)

    def test_a_decimal_context_counts_without_its_flags(self):
        used = decimal.Context(prec=10)
        used.divide(decimal.Decimal(1), decimal.Decimal(3))  # Sets the Inexact and Rounded flags.
        assert _origin(Holder(used).fetch) == _origin(Holder(decimal.Context(prec=10)).fetch)
        assert _origin(Holder(decimal.Context(prec=10)).fetch) != _origin(Holder(decimal.Context(prec=12)).fetch)

    def test_hash_objects_count_by_type(self):
        assert _origin(Holder(hashlib.sha256(b"key")).fetch) == _origin(Holder(hashlib.sha256(b"key")).fetch)


# -- Values that used to read alike -----------------------------------------------------------------------------------


class Secret(str):
    def __repr__(self):
        return "'***'"


class Tagged(str):
    def __new__(cls, text, lang):
        made = super().__new__(cls, text)
        made.lang = lang
        return made


class FixedOffset(datetime.tzinfo):  # No repr of its own.
    def __init__(self, hours):
        self.offset = datetime.timedelta(hours=hours)

    def utcoffset(self, dt):
        return self.offset


class Unlistable(dict):
    def items(self):
        raise RuntimeError("not today")


def backend(module):
    """A class named Backend in *module*, as two plugin modules would each define one."""
    return type("Backend", (), {"__module__": module, "__init__": lambda self, **kw: self.__dict__.update(kw)})


def query(status):
    return {"query": {"bool": {"must": [{"bool": {"should": [{"term": {"status": status}}]}}]}}}


def ini(url):
    parser = configparser.ConfigParser()
    parser.read_dict({"api": {"url": url}})
    return parser


class TestValuesThatUsedToReadAlike:
    def test_a_query_nested_deeper_than_eight_levels(self):
        assert configuration(partial(apply, query("active"))) != configuration(partial(apply, query("deleted")))
        first = argparse.Namespace(limit=10, query=query("a"))
        assert configuration(partial(apply, first)) != configuration(partial(apply, argparse.Namespace(limit=20, query=query("a"))))

    def test_classes_of_one_name_in_two_modules(self):
        s3, gcs = backend("plug.s3"), backend("plug.gcs")
        assert configuration(partial(apply, s3(bucket="b"))) != configuration(partial(apply, gcs(bucket="b")))
        assert configuration(partial(apply, s3())) != configuration(partial(apply, gcs()))

    def test_str_subclasses(self):
        assert configuration(partial(apply, Secret("prod-key"))) != configuration(partial(apply, Secret("staging-key")))
        assert configuration(partial(apply, Tagged("hi", "en"))) != configuration(partial(apply, Tagged("hi", "fr")))

    def test_dates_with_a_timezone_of_your_own(self):
        zone = FixedOffset(1)
        first = datetime.datetime(2024, 1, 1, tzinfo=zone)
        assert configuration(partial(apply, first)) != configuration(partial(apply, datetime.datetime(2025, 1, 1, tzinfo=zone)))

    def test_ints_too_long_to_print(self):
        assert configuration(partial(apply, 10**5000)) != configuration(partial(apply, 10**5000 + 1))

    def test_one_part_that_will_not_be_described(self):
        assert _origin(Pair(Unlistable(), "eu").fetch) != _origin(Pair(Unlistable(), "us").fetch)

    def test_a_large_value_that_cannot_be_pickled(self):
        first, second = [threading.Lock(), *range(25_000)], [threading.Lock(), *range(1, 25_001)]
        assert configuration(partial(apply, first)) != configuration(partial(apply, second))

    def test_library_objects_holding_a_sentinel_or_an_empty_helper(self):
        assert _origin(Holder(ini("https://prod")).fetch) != _origin(Holder(ini("https://staging")).fetch)
        first, second = http.client.HTTPConnection("a.example"), http.client.HTTPConnection("b.example")
        assert _origin(Holder(first).fetch) != _origin(Holder(second).fetch)


# -- References among objects -----------------------------------------------------------------------------------------


class Peer:
    def __init__(self, n):
        self.n = n
        self.peer = None

    def handle(self, x):
        return x


def peers():
    first, second = Peer(1), Peer(2)
    first.peer, second.peer = second.handle, first.handle
    return first, second


class Link:
    def __init__(self, after, leaf=None):
        self.after = after
        self.leaf = leaf

    def handle(self, x):
        return x


def chain(leaf, length=400):
    node = Link(None, leaf)
    for _ in range(length):
        node = Link(node.handle)  # Each holds the next one's bound method.
    return node


class StrategyParser:
    def __init__(self, strict):
        self.strict = strict
        self._impl = self._strict if strict else self._lenient  # Its own bound method.

    def _strict(self, line):
        return line

    def _lenient(self, line):
        return line.strip()

    def parse(self, line):
        return self._impl(line)


class TestReferencesAmongObjects:
    def test_two_objects_holding_each_others_methods_read_alike_in_either_order(self):
        first, second = peers()
        _origin(first.handle)
        after_first = _origin(second.handle)
        _, second = peers()
        assert _origin(second.handle) == after_first

    def test_a_long_chain_of_objects(self):
        assert _origin(chain("a").handle) != _origin(chain("b").handle)
        assert _origin(chain("a").handle) == _origin(chain("a").handle)

    def test_a_chain_read_from_deep_in_the_stack(self):
        def deep(n):
            return _origin(chain("a").handle) if n == 0 else deep(n - 1)

        assert deep(600) == _origin(chain("a").handle)

    def test_several_threads_reading_one_object_at_once(self):
        expected = _origin(StrategyParser(True).parse)
        for _ in range(20):
            parser = StrategyParser(True)
            barrier = threading.Barrier(8)
            seen = []

            def read(parser=parser, barrier=barrier, seen=seen):
                barrier.wait()
                seen.append(_origin(parser.parse))

            threads = [threading.Thread(target=read) for _ in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            assert set(seen) == {expected}


# -- Callables that could not be read ---------------------------------------------------------------------------------


class ClosedBuffer:
    __slots__ = ()

    def __buffer__(self, flags):
        raise RuntimeError("closed")


class TestCallablesThatCouldNotBeRead:
    def test_a_dead_weak_proxy(self):
        target = Holder(1)
        proxy = weakref.proxy(target)
        del target
        gc.collect()
        assert configuration(partial(apply, proxy)) == configuration(partial(apply, proxy))

    def test_a_mock_that_claims_to_be_a_partial(self):
        assert configuration(mock.Mock(spec=functools.partial)) is not None

    def test_a_buffer_that_refuses_to_export(self):
        assert configuration(partial(apply, ClosedBuffer())) is not None


# -- Your own code ----------------------------------------------------------------------------------------------------


class Worker(threading.Thread):
    def __init__(self, base_url):
        super().__init__(daemon=True)
        self.base_url = base_url

    def fetch(self, path):
        return path


@pytest.fixture
def installed(monkeypatch, tmp_path):
    """Import a module from *tmp_path*, classified as an installed package."""
    original = _fingerprint._source_of
    loaded = []

    def install(name, source):
        (tmp_path / f"{name}.py").write_text(source, encoding="utf-8")
        loaded.append(name)
        return importlib.import_module(name)

    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(_fingerprint, "_source_of", lambda module: "installed" if module in loaded else original(module))
    yield install
    for name in loaded:
        sys.modules.pop(name, None)


class TestYourOwnCode:
    def test_your_subclass_of_a_resource_type(self):
        assert _origin(Worker("https://prod").fetch) != _origin(Worker("https://staging").fetch)
        assert _origin(Worker("https://prod").fetch) == _origin(Worker("https://prod").fetch)  # Thread names differ.

    def test_your_subclass_of_a_library_class_that_picks_what_it_pickles(self, installed):
        vendor = installed(
            "osiiso_test_vendorlib",
            "class Session:\n"
            "    __attrs__ = ['headers']\n"
            "    def __init__(self):\n"
            "        self.headers = {}\n"
            "    def __getstate__(self):\n"
            "        return {name: getattr(self, name) for name in self.__attrs__}\n",
        )

        class ApiSession(vendor.Session):
            def __init__(self, base_url):
                super().__init__()
                self.base_url = base_url

            def fetch(self, path):
                return path

        assert _origin(ApiSession("https://prod").fetch) != _origin(ApiSession("https://staging").fetch)

    def test_your_own_package_is_your_code_even_when_installed(self, installed):
        app = installed(
            "osiiso_test_myapp",
            "import threading\n"
            "class Exporter:\n"
            "    def __init__(self, bucket):\n"
            "        self.bucket = bucket\n"
            "        self.lock = threading.Lock()\n"
            "class Job:\n"
            "    def __init__(self, exporter):\n"
            "        self.exporter = exporter\n"
            "    def run(self, x):\n"
            "        return x\n",
        )
        assert _origin(app.Job(app.Exporter("prod")).run) != _origin(app.Job(app.Exporter("staging")).run)


# -- The store --------------------------------------------------------------------------------------------------------


class TestTheStore:
    def test_a_result_recorded_by_hand_overrides_the_callables_own(self, cp):
        run_map(cp, Echo("prod").fetch, [1])
        cp.record("fetch", "1", "FIXED")
        assert run_map(cp, Echo("prod").fetch, [1]) == (("FIXED",), [0])

    def test_results_under_an_explicit_namespace_are_not_taken_by_a_default_one(self, cp, caplog):
        run_map(cp, Echo("prod").fetch, [1], namespace="fetch")
        with caplog.at_level(logging.WARNING, logger="osiiso"):
            assert run_map(cp, Echo("staging").fetch, [1]) == (("staging:1",), [1])
        assert "explicit namespace=" in caplog.text
        assert run_map(cp, Echo("qa").fetch, [1], namespace="fetch")[1] == [0]  # An explicit namespace shares them.

    def test_a_row_that_cannot_be_handed_back_gives_way_to_one_that_can(self, tmp_path):
        path = tmp_path / "run.sqlite"
        with Checkpoint(path, store_values=False) as cp:
            cp.record("ns", "7")  # Recorded without a value, by hand.
        for attempts in ([1], [0]):  # Opened to keep values: it runs once, and then its own result is restored.
            with Checkpoint(path) as cp:
                assert run_map(cp, twice, [7], namespace="ns") == ((14,), attempts)

    def test_the_warning_is_given_once_per_namespace_and_callable(self, cp, caplog):
        run_map(cp, Echo("prod").fetch, [1])
        with caplog.at_level(logging.WARNING, logger="osiiso"):
            for i in range(3):
                run_map(cp, Echo(f"run{i}").fetch, [1])
        assert caplog.text.count("configured differently") == 1

    def test_a_store_with_a_view_on_it_is_upgraded(self, tmp_path):
        path = tmp_path / "earlier.sqlite"
        db = sqlite3.connect(path)
        db.executescript(
            "CREATE TABLE completions (namespace TEXT NOT NULL, key TEXT NOT NULL, value BLOB, encoding TEXT NOT NULL, "
            "name TEXT, recorded_at REAL NOT NULL, PRIMARY KEY (namespace, key));"
            "CREATE VIEW progress AS SELECT namespace, COUNT(*) AS done FROM completions GROUP BY namespace;"
        )
        db.commit()
        db.close()
        with Checkpoint(path) as cp:
            run_map(cp, Echo("prod").fetch, [1])
            assert run_map(cp, Echo("staging").fetch, [1]) == (("staging:1",), [1])
        db = sqlite3.connect(path)
        assert db.execute("SELECT done FROM progress").fetchone() == (2,)  # The view still works.
        db.close()

    def test_an_upgrade_that_fails_for_another_reason_says_so(self, tmp_path, monkeypatch, caplog):
        path = tmp_path / "earlier.sqlite"
        db = sqlite3.connect(path)
        db.execute(
            "CREATE TABLE completions (namespace TEXT NOT NULL, key TEXT NOT NULL, value BLOB, encoding TEXT NOT NULL, "
            "name TEXT, recorded_at REAL NOT NULL, PRIMARY KEY (namespace, key))"
        )
        db.commit()
        db.close()

        class Full(sqlite3.Connection):
            def execute(self, sql, *args):
                if sql.startswith("INSERT INTO completions_upgrade"):
                    raise sqlite3.OperationalError("database or disk is full")
                return super().execute(sql, *args)

        connect = sqlite3.connect
        monkeypatch.setattr(sqlite3, "connect", lambda *args, **kwargs: connect(*args, factory=Full, **kwargs))
        with caplog.at_level(logging.WARNING, logger="osiiso"), Checkpoint(path):
            pass
        assert "could not be upgraded" in caplog.text and "disk is full" in caplog.text


# -- Stable across processes ------------------------------------------------------------------------------------------


class TestStableAcrossProcesses:
    def test_a_large_set_of_strings(self, tmp_path):
        script = tmp_path / "large_set.py"
        script.write_text(
            "from functools import partial\n"
            "from osiiso.core import _origin\n"
            "def job(*args):\n"
            "    return args\n"
            "print(_origin(partial(job, {f'domain{i}.example' for i in range(25_000)})))\n",
            encoding="utf-8",
        )
        seen = {run_script(script, PYTHONHASHSEED=seed) for seed in ("1", "2", "3")}
        assert len(seen) == 1, seen

    def test_a_large_value_holding_objects_with_sets(self, tmp_path):
        script = tmp_path / "large_objects.py"
        script.write_text(
            "from functools import partial\n"
            "from osiiso.core import _origin\n"
            "class Tagged:\n"
            "    def __init__(self, i):\n"
            "        self.tags = {f't{i}', f'u{i}', 'common'}\n"
            "def job(*args):\n"
            "    return args\n"
            "print(_origin(partial(job, [Tagged(i) for i in range(25_000)])))\n",
            encoding="utf-8",
        )
        seen = {run_script(script, PYTHONHASHSEED=seed) for seed in ("1", "2")}
        assert len(seen) == 1, seen

    def test_a_singledispatch_function_whatever_was_registered_before(self, tmp_path):
        script = tmp_path / "dispatch.py"
        script.write_text(
            "import abc, functools, sys\n"
            "from osiiso.core import _origin\n"
            "@functools.singledispatch\n"
            "def process(x):\n"
            "    return x\n"
            "@process.register(str)\n"
            "def process_text(x):\n"
            "    return x.upper()\n"
            "if sys.argv[1] == 'late':\n"
            "    class Marker(abc.ABC):\n"
            "        pass\n"
            "    Marker.register(int)  # Moves the cache token singledispatch keeps.\n"
            "    process(1)\n"
            "print(_origin(process))\n",
            encoding="utf-8",
        )
        assert run_script(script, "plain") == run_script(script, "late")

    def test_objects_whose_repr_shows_an_address(self, tmp_path):
        script = tmp_path / "hashers.py"
        script.write_text(
            "import hashlib, hmac\n"
            "from osiiso.core import _origin\n"
            "class Signer:\n"
            "    def __init__(self):\n"
            "        self.mac = hmac.new(b'key', digestmod='sha256')\n"
            "        self.hasher = hashlib.sha256()\n"
            "    def sign(self, x):\n"
            "        return x\n"
            "print(_origin(Signer().sign))\n",
            encoding="utf-8",
        )
        assert len({run_script(script) for _ in range(2)}) == 1
