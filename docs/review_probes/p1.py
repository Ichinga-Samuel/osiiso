import dataclasses

from osiiso import ClosedError, ExecutionError, OsiisoError, QueueFullError, RunSummary, TaskOptions, TaskResult
from osiiso.options import _DEFAULT, OPTION_FIELDS, resolve_opts

print("1.", OPTION_FIELDS == {f.name for f in dataclasses.fields(TaskOptions)})
print("2.", resolve_opts(None, {}) is _DEFAULT)
base = TaskOptions(retries=2)
print("3.", resolve_opts(base, {}) is base)
merged = resolve_opts(base, {"priority": 1})
print("4.", merged.retries, merged.priority, merged is base)
try:
    resolve_opts(None, {"retry": 1})
except TypeError as e:
    print("5.", "TypeError:", e)
for bad in ({"timeout": 0}, {"retries": -1}, {"backoff": 0}, {"delay": 1, "run_at": 2}):
    try:
        TaskOptions(**bad)
    except ValueError as e:
        print("6.", "ValueError:", e)
try:
    base.replace(retry_delay=-1)
except ValueError as e:
    print("7.", "replace() re-validates:", e)
print("8.", all(issubclass(c, OsiisoError) for c in (ClosedError, QueueFullError, ExecutionError)))

ok = TaskResult("a", "f", "succeeded", value=1)
bad = TaskResult("b", "f", "failed", exception=ValueError("x"))
can = TaskResult("c", "g", "cancelled", group_id="grp")
print("9.", str(ExecutionError([bad, can])), "|", str(ExecutionError([])))
s = RunSummary.from_results([ok, bad, can])
print("10.", s.total_submitted, s.succeeded, s.failed, s.cancelled, s.ok, s.values, [r.task_id for r in s.errors])
print("11.", sorted(s.by_name()), list(s.by_group()), [r.task_id for r in s.successes()], [r.task_id for r in s.cancellations()])
for flag in (False, True):
    try:
        s.raise_for_errors(include_cancelled=flag)
    except ExecutionError as e:
        print("12.", f"include_cancelled={flag}:", e, len(e.results))
print("13.", RunSummary.from_results([ok], timed_out=True).ok)