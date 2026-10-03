from functools import partial

from osiiso.core import _call_keyable, _callable_name, _fan, _group_entry, _RateGate, _stop_task, _Task, _task_key


def f(x=0):
    return x


async def co():
    pass


class Callable:
    def __call__(self):
        pass


# print("1.", _callable_name(f), _callable_name(partial(f, x=1)), _callable_name(partial(partial(f), x=1)), _callable_name(lambda: 0), _callable_name(Callable()))
# c = co()
# print("2.", _callable_name(c))
# c.close()
print("3.", _fan(f, (1, 2))[1], _fan(f, 5)[1], _fan(f, [1, 2])[1], type(_fan(f, {"x": 1})[0]).__name__, _fan(f, {"x": 1})[1])
# print("4.", _call_keyable(f, (1,)), _call_keyable(partial(f, 7), (1,)))
# print("5.", _task_key((1, 2), None), _task_key([1, 2], None), _task_key("a", lambda e: e.upper()))
# try:
#     _group_entry("oops")
# except TypeError as e:
#     print("6.", "TypeError:", e)
# gate = _RateGate(rate=10, burst=3)
# print("7.", [round(gate.reserve(), 2) for _ in range(5)])
# print("8.", _stop_task(99) > _Task(priority=10**9, seq=0), _Task(1, 5) < _Task(1, 6), _Task(0, 9) < _Task(1, 0))