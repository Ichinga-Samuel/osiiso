# Resumable Runs

Long fan-outs fail partway. You are 30,000 URLs into a 50,000-URL scrape when
the process dies, and the expensive question is not "what was queued?" but
"which inputs am I already done with?"

[`Checkpoint`](../reference/checkpoint.md) answers exactly that, and nothing
more.

## The problem it solves

```python
from osiiso import Checkpoint, ThreadQueue

with Checkpoint("scrape.sqlite") as cp, ThreadQueue(workers=8, rate=5) as q:
    grp = q.group(fetch, urls, checkpoint=cp, retries=3)
    q.run()

pages = grp.values()
```

Run this once and it fetches everything. Kill it halfway and run it again: the
URLs that already succeeded are **not submitted at all**, and `pages` still
contains all 50,000 values in input order — the finished ones read back from
the store, the rest freshly fetched.

## What is actually stored

For each input that succeeded:

- a **key** derived from the input (its canonical JSON, by default)
- the **value** the task returned (unless you set `store_values=False`)
- a namespace, the task name, and a wall-clock timestamp
- under a default namespace, which callable recorded it: its `module.qualname`,
  plus a digest of its configuration when it has one (see
  [Namespaces](#namespaces))

That is the whole schema. The callable itself is never persisted, so closures,
lambdas, and bound methods all work. (A lambda has no name of its own, so it
needs an explicit `namespace=`, or `key=` inside a heterogeneous group; see
[Namespaces](#namespaces).)

!!! note "Not a durable queue"
    This is completion tracking, not durability. Nothing recovers work that was
    *queued but never started* — those inputs simply run again on the next
    pass, which is exactly what you want for a retryable fan-out. If you need
    tasks to survive independently of the calling process, use a real broker
    (Celery, dramatiq, RQ).

## Only successes are recorded

Failures and cancellations leave no record, so they retry next run:

```python
with Checkpoint("run.sqlite") as cp, ThreadQueue(workers=4) as q:
    q.map(flaky, items, checkpoint=cp, retries=2)
    summary = q.run()

print(summary.failed, "failed — they will run again next time")
```

This is why `retries=` and `checkpoint=` compose cleanly: retries handle
transient failure *within* a run, the checkpoint handles it *across* runs.

## Idempotency is still your job

A checkpoint records a completion **after** the task returns. If the process
dies between the side effect and the write, that input runs again — this is
at-least-once, not exactly-once. For tasks that charge cards or send email,
make the operation idempotent (an idempotency key, an upsert) or accept the
duplicate.

## Choosing keys

The default key is the input's canonical JSON, which is right when inputs are
URLs, ids, or small dicts. Pass `key=` when they are not:

```python
q.map(process, records, checkpoint=cp, key=lambda r: r["id"])
```

If an input is not JSON-encodable and you did not pass `key=`, submission
raises `TypeError` rather than silently producing a key that never matches.
A `key=` function must return a value for every input: returning `None` raises
`TypeError`, because all such inputs would share one key.

A tuple input is splatted into positional arguments, while a list input is
passed as one argument, so their keys differ too: `(1, 2)` and `[1, 2]` never
restore each other's results. JSON cannot tell the two apart *inside* an
argument, though. If a nested tuple-versus-list difference changes what your
function does, pass `key=`.

## Namespaces

Each fan-out gets a namespace inside the store, defaulting to the callable's
name (looking through `functools.partial`, so `partial(fetch, session)` is
namespaced as `"fetch"`). A lambda has no usable name, since every lambda is
called `<lambda>`, so checkpointing one without `namespace=` raises
`ValueError`. One file can track many different operations:

```python
with Checkpoint("pipeline.sqlite") as cp, ThreadQueue(workers=8) as q:
    q.map(download, urls, checkpoint=cp)      # namespace "download"
    q.run()
    q.map(parse, urls, checkpoint=cp)         # namespace "parse" — same urls, separate tracking
    q.run()
```

A default namespace is only a bare name, so the store also remembers which
callable recorded each result under one, and hands results back only to that
callable:

- **Its code**, as `module.qualname`. A *different* function that happens to
  share the name, in another module or class, does not get them.
- **Its configuration**, when it has one. Bound methods of two objects
  (`prod.fetch` and `staging.fetch`), two instances of one callable class,
  two closures from one factory, two partials of one function, and a
  classmethod called on two subclasses share their code but compute
  different things, so they keep their results apart.

Each configuration keeps its own results side by side in the store, so they
can take turns on the same inputs without undoing each other's progress. When
results recorded by another callable are passed over, their inputs run again,
and a warning says which callable recorded them and whether it was configured
differently.

```python
prod, staging = Client("https://api.example.com"), Client("https://staging.example.com")

q.map(prod.fetch, ids, checkpoint=cp)       # recorded for prod
q.map(staging.fetch, ids, checkpoint=cp)    # runs: staging is configured differently
q.map(Client("https://api.example.com").fetch, ids, checkpoint=cp)  # restored: prod's configuration
```

What counts as configuration:

- for a bound method or a callable object, the object's attributes (or its
  `__getstate__()`, when your own class defines one); for a classmethod, its
  class;
- for a closure, the values it captures, and for a decorated function, the
  function it wraps (`__wrapped__`); for a function a factory makes (or a
  lambda), also its default arguments (`def scale(x, f=factor)`);
- for a partial, the arguments it binds.

A function counts by its name when that name leads back to it. When it does
not, what tells it apart counts as well: which of a factory's same-named
definitions it is (`if fast: def run(...)` / `else: def run(...)`), or, for
a lambda, a function made by `exec` or a template engine, or one of several
module-level functions named alike, its code.

Values count by content: strings, numbers, dates, paths, enums, containers
(dicts in their order), buffers, loggers (by name), and functions and methods
along with their own configuration. Types count with their module. Your own
classes count by their attributes, at any depth, less values a class computes
from the others (`functools.cached_property`); so do the classes a factory
makes, by their class attributes. A class from a library (the standard library
or an installed package other than the callable's own) counts by its
attributes only when they are plain data: one that holds a resource anywhere
inside, such as a session or a client with its connection pool, counts by its
type alone, so the new one a restarted process creates still matches.
Threads, locks, sockets, files, event loops, executors, weak references, and
random number generators always count by type, and so does state a library
gathers as it runs (a cookie jar). A value too large or too deeply nested to
describe part by part counts by a digest of its content.

Each object, function, and dict, list, or set that an object or a callable
holds, is read the first time a checkpoint meets it, and that reading holds
for as long as it lives, wherever it appears again. (A value that cannot be
weakly referenced, such as a dict or an object of a class with `__slots__` but
no `__weakref__`, keeps its reading while it is among the 16,384 most recently
read.) So state gained as tasks
run (a cache, a counter) does not stop a retry in the same process from
resuming, even when the retry builds a new partial or closure around it, and
a later stage of a resumed run resumes too, although the earlier stages that
fill a shared cache were restored rather than run. Objects that refer to each
other read the same whichever is read first.

A namespace you name yourself is yours to share: neither the code nor the
configuration is checked under it. Its results are not taken, though, by a
callable whose namespace was defaulted to the same name: pass the namespace
there too to use them. A result recorded by hand with `record()` is used by
any callable, and wins over one the callable recorded earlier. Neither the code
nor the configuration is checked by a `Checkpoint` subclass that overrides
`lookup()` or `record()`, which keeps the 1.1 behaviour.

!!! warning "What the store cannot see"
    - **Reconfiguring in place.** Changing an object, or a dict or list it
      holds, after it was first used (`client.base_url = ...`,
      `params["region"] = ...`) is not noticed, because it was read when first
      used. Build a new one for a new configuration.
    - **Configuration that changes from run to run.** A timestamp, a token, or
      a random id among an object's attributes keeps its results from being
      restored after a restart; so does state it gains before it is first
      used, when steps a restart skips create it (a session opened lazily by
      an earlier step). The warning names the callable, once per namespace.
      Leave such attributes out of a `__getstate__()` of your class (it must
      not change the object), or pass `namespace=`, which shares results
      whatever the configuration. Each configuration keeps its own rows, so a
      store used this way grows by one set of results per run: `clear()` it.
    - **Changing a function's code.** Editing a function between runs is not
      noticed. Start a new namespace (`namespace="fetch-v2"`) when a change
      should invalidate what is stored.
    - **Settings read from elsewhere.** What a callable reads as it runs from
      outside itself (a module-level setting, a class attribute, an
      environment variable, a file) is not part of its configuration, so two
      runs that differ only there look the same. Pass the setting in (as an
      attribute, a closure value, or a partial's argument), or give each
      setting its own `namespace=`.
    - **Library objects that count by type.** Two of your objects that differ
      only inside a library object counted by its type (the region of a
      client, say) look the same. Keep the setting on your own object as well
      (`self.region = region`), or give each its own `namespace=`.
    - **Library objects that hide their state.** A library object that keeps
      what configures it out of reach (`functools.cmp_to_key(...)`, a C
      object) counts by its type.
    - **A store that was not upgraded.** A store that cannot be written
      (read-only media), or whose upgrade failed (a warning says why), keeps
      the layout of the version that wrote it, with one result per input:
      there, configurations share and replace each other's results.

Set `namespace=` explicitly when the callable is renamed or moved to another
module, when you want to force a re-run under a new name
(`namespace="fetch-v2"`), or for heterogeneous groups, where it (or an explicit
`group_id=`) is required:

```python
q.group([(extract, "db"), (transform, raw), (load, dest)],
        checkpoint=cp, namespace="etl-nightly")
```

In this form each entry is keyed by its callable's name plus its arguments. A
lambda or a bare awaitable has nothing to tell it from the next one, so a
checkpointed group that contains one needs `key=` as well; without it,
submission raises `ValueError`.

## Side-effecting tasks

When the return value is irrelevant, skip storing it:

```python
cp = Checkpoint("uploads.sqlite", store_values=False)

with ThreadQueue(workers=4) as q:
    q.map(upload, paths, checkpoint=cp, retries=3)
    q.run()
```

Restored handles then carry `None`, and their result message says
`"restored from checkpoint (value not retained)"`. Don't call `values()` on a
resumed run in this mode and expect data back.

If the same file is later opened with `store_values=True` (the default), the
inputs that were recorded without a value are not restored: they run again, so
that every restored handle carries a real value.

## Reading the summary

Restored tasks never enter the queue, so the
[`RunSummary`](../reference/runsummary.md) describes only the work this run
actually performed:

```python
q.map(process, items, checkpoint=cp)
summary = q.run()
print(f"{summary.total_submitted} of {len(items)} still needed doing")
```

Individual restored results are identifiable by `attempts == 0`.

## Shortcuts

The one-shot helpers take the same arguments, which makes a resumable fan-out
a one-liner:

```python
pages = tmap(fetch, urls, workers=8, retries=2, checkpoint=cp)
```

## Inspecting and resetting

The store is a plain SQLite file — readable with any SQLite tool:

```python
cp.count()             # completions across all namespaces
cp.count("fetch")      # just this one
cp.namespaces()        # every namespace present
cp.clear("fetch")      # forget one namespace so it runs again
cp.clear()             # forget everything
```

## Ordering the context managers

Close the queue **before** the checkpoint, so every completion callback has
fired. Listing them in this order gets it right, since context managers unwind
in reverse:

```python
with Checkpoint("run.sqlite") as cp, ThreadQueue(workers=8) as q:
    ...
```

Using a closed store raises `RuntimeError`.
