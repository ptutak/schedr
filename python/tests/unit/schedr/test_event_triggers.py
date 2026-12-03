"""Event triggers: what a DAG file says, and what a trigger does when it runs."""

import asyncio
import threading
import time
from collections.abc import AsyncIterator, Callable, Coroutine
from datetime import UTC, datetime, timedelta

import pytest

from schedr import Dag, Event, Every, ReceivedEvent, dag_ctx, task, trigger
from schedr.runner import waiting
from schedr.runner.task import _tell_event  # pyright: ignore[reportPrivateUsage]
from schedr.runner.waiting import run_trigger
from schedr.testing import run_trigger as run_trigger_for_test
from schedr.testing import task_context
from schedr.triggers import Trigger


@trigger
async def yields(after: str | None, prefix: str = "p") -> AsyncIterator[Event[int]]:
    """Yields one event."""
    yield Event(f"{prefix}{after}", 1)


_SAME_NAME = yields


@trigger.poke(every=timedelta(milliseconds=1))
async def pokes(after: str | None) -> list[Event[int]]:
    """Returns one event per call."""
    return [Event(f"{after}x", 1)]


def _defined(name: str = "d") -> dict[str, object]:
    with Dag(name, trigger=yields(prefix="q")) as dag:

        @task
        def reads(key: str, data: int, at: datetime) -> str:
            return f"{key}{data}{at}"

        reads(dag_ctx.event.key, dag_ctx.event.data, dag_ctx.event.at)
    return dag.model.to_json()


def test_a_dag_with_a_trigger_is_valid_json_with_its_function_as_a_hidden_sensor(
    validate: Callable[[str, object], None],
) -> None:
    written = _defined()
    validate("Dag", written)
    trigger_json = written["trigger"]
    assert isinstance(trigger_json, dict)
    assert trigger_json["kind"] == "event"
    assert trigger_json["task"]["id"] == "yields"
    assert trigger_json["task"]["kind"] == "sensor"
    assert trigger_json["task"]["mode"] == "loop"
    assert [t["id"] for t in written["tasks"]] == ["reads"]


def test_a_poke_says_how_often() -> None:
    written = pokes().to_model().to_json()
    assert written["task"]["mode"] == "poke"
    assert written["task"]["every_ms"] == 1


def test_options_reach_the_json() -> None:
    start = datetime(2030, 1, 1, tzinfo=UTC)
    written = (
        yields()
        .override(queue="io", restart_if_idle=timedelta(seconds=2), start=start)
        .to_model()
        .to_json()
    )
    assert written["task"]["settings"]["queue"] == "io"
    assert written["restart_if_idle_ms"] == 2000
    assert written["start"].startswith("2030-01-01")


def test_a_function_has_to_be_async_and_take_after_first() -> None:
    def plain(after: str | None) -> list[Event[int]]:
        return [Event(str(after), 1)]

    with pytest.raises(TypeError, match="async generator"):
        trigger(plain)

    async def no_after(prefix: str) -> AsyncIterator[Event[int]]:
        yield Event(prefix, 1)

    with pytest.raises(TypeError, match="first parameter is `after"):
        trigger(no_after)

    # Decision 489: a poke may be a plain `def`; one that yields is refused.
    plain_poke = trigger.poke(every=timedelta(seconds=1))(plain)
    assert plain_poke().to_model().to_json()["task"]["every_ms"] == 1000

    def lines(after: str | None) -> object:
        yield Event(str(after), 1)

    with pytest.raises(TypeError, match="yields"):
        trigger.poke(every=timedelta(seconds=1))(lines)  # type: ignore[arg-type]


def test_arguments_are_checked_and_after_is_schedr_s() -> None:
    with pytest.raises(TypeError, match="schedr fills in `after`"):
        yields(after="a")
    with pytest.raises(TypeError, match="nope"):
        yields(nope=1)


def test_an_event_needs_a_key_and_an_aware_time() -> None:
    with pytest.raises(TypeError, match="non-empty string"):
        Event(1)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="non-empty string"):
        asyncio.run(_tell_event(_NeverAsked(), Event(), None, 1024))
    with pytest.raises(TypeError, match="time-zone aware"):
        Event("a", at=datetime(2030, 1, 1))


class _NeverAsked:
    """A channel an event without a key never reaches."""

    def ask(self, message: dict[str, object]) -> dict[str, object]:
        raise AssertionError(f"told {message}")

    def send(self, message: dict[str, object]) -> None:
        raise AssertionError(f"sent {message}")

    async def tell_event(self, message: dict[str, object], in_flight: int) -> None:
        raise AssertionError(f"told {message}, {in_flight} in flight")

    async def all_stored(self) -> None:
        raise AssertionError("waited for events never told")


def _define(starts: Trigger, body: Callable[[], object]) -> None:
    with Dag("d", trigger=starts):
        body()


def test_a_key_too_long_for_storing_is_refused() -> None:
    assert Event("k" * 1024).key
    for key in ("k" * 1025, "a\0b", "a\nb", "a\x1bb", "ż" * 513):
        with pytest.raises(TypeError, match="at most 1024 bytes"):
            Event(key)


def test_a_task_named_as_the_function_is_refused() -> None:
    @task
    def yields() -> int:
        return 1

    with pytest.raises(ValueError, match="has the name of its trigger's function"):
        _define(_SAME_NAME(), yields)


def test_dag_ctx_event_needs_an_event_trigger() -> None:
    @task
    def reads(key: str) -> str:
        return key

    with pytest.raises(ValueError, match=r"dag_ctx\.event"):
        _define(Every(timedelta(minutes=1)), lambda: reads(dag_ctx.event.key))


def test_the_datas_type_is_checked_against_the_parameter() -> None:
    @task
    def reads(data: str) -> str:
        return data

    with pytest.raises(TypeError):
        _define(yields(), lambda: reads(dag_ctx.event.data))


def _no_poke(error: str | None) -> None:
    raise AssertionError(error)


def test_a_generator_tells_what_it_yields_in_order_and_starts_after_the_bookmark() -> None:
    told: list[str] = []

    async def tell(event: Event[object]) -> None:
        told.append(event.key)

    async def gives(after: str | None, n: int) -> AsyncIterator[Event[int]]:
        for i in range(n):
            yield Event(f"{after}-{i}", i)

    asyncio.run(run_trigger(gives, {"n": 3}, {}, "b", tell, _no_poke))
    assert told == ["b-0", "b-1", "b-2"]


class _Enough(BaseException):
    """Ends a poke's calls."""


def _poking(
    function: Callable[..., object], calls: int = 3, every_ms: int = 1
) -> tuple[list[str], list[str | None]]:
    told: list[str] = []
    poked: list[str | None] = []

    async def tell(event: Event[object]) -> None:
        told.append(event.key)

    def said(error: str | None) -> None:
        poked.append(error)
        if len(poked) == calls:
            raise _Enough

    with pytest.raises(_Enough):
        asyncio.run(run_trigger(function, {}, {"every_ms": every_ms}, None, tell, said))
    return told, poked


def test_a_poke_is_called_again_from_the_last_key_told() -> None:
    seen: list[str | None] = []

    async def gives(after: str | None) -> list[Event[int]]:
        seen.append(after)
        return [Event(f"{len(seen)}", 0)]

    told, poked = _poking(gives)
    assert seen == [None, "1", "2"]
    assert told == ["1", "2", "3"]
    assert poked == [None, None, None]


def test_a_raising_poke_keeps_its_bookmark_says_why_and_is_called_again() -> None:
    seen: list[str | None] = []

    async def fails(after: str | None) -> list[Event[int]]:
        seen.append(after)
        if len(seen) == 2:
            raise ValueError("not now")
        return [Event(f"{len(seen)}", 0)]

    told, poked = _poking(fails)
    assert seen == [None, "1", "1"]
    assert told == ["1", "3"]
    assert poked == [None, "ValueError: not now", None]


def test_a_poke_past_its_time_tells_nothing_and_says_so() -> None:
    async def slow(after: str | None) -> list[Event[int]]:
        await asyncio.sleep(60)
        return [Event(str(after), 0)]

    async def blocks(after: str | None) -> list[Event[int]]:
        time.sleep(0.02)
        return [Event(str(after), 0)]

    for function in (slow, blocks):
        told, poked = _poking(function, calls=1)
        assert told == []
        assert "PokeTooSlowError" in str(poked[0])


def test_a_poke_with_nothing_to_say_tells_nothing() -> None:
    async def quiet(after: str | None) -> list[Event[int]]:
        return [] if after is None else [Event(after, 0)]

    assert _poking(quiet) == ([], [None, None, None])


def test_run_trigger_gives_a_trigger_s_first_events() -> None:
    assert [e.key for e in run_trigger_for_test(yields(prefix="q"), after="b")] == ["qb"]
    assert [e.key for e in run_trigger_for_test(yields, after=None)] == ["pNone"]
    assert [e.key for e in run_trigger_for_test(pokes, after="a", take=2)] == ["ax", "axx"]


def test_run_trigger_says_what_went_wrong() -> None:
    @trigger.poke(every=timedelta(milliseconds=1))
    async def fails(after: str | None) -> list[Event[int]]:
        raise ValueError(str(after))

    @trigger.poke(every=timedelta(milliseconds=1))
    async def quiet(after: str | None) -> list[Event[int]]:
        return [] if after is None else [Event(after, 1)]

    with pytest.raises(RuntimeError, match="ValueError: None"):
        run_trigger_for_test(fails)
    with pytest.raises(TimeoutError):
        run_trigger_for_test(quiet, timeout=timedelta(milliseconds=20))
    with pytest.raises(ValueError, match="at least 1"):
        run_trigger_for_test(quiet, take=0)


def test_task_context_gives_dag_ctx_event() -> None:
    at = datetime(2030, 1, 1, tzinfo=UTC)
    with task_context(event=Event("k", {"n": 1}, at=at)):
        assert dag_ctx.event.key == "k"
        assert dag_ctx.event.data == {"n": 1}
        assert dag_ctx.event.at == at
    planned = datetime(2031, 1, 1, tzinfo=UTC)
    with task_context(event=Event("k"), planned_for=planned):
        assert dag_ctx.event.data is None
        assert dag_ctx.event.at == planned
    with task_context(), pytest.raises(RuntimeError, match="started by no event"):
        _ = dag_ctx.event.key


def test_a_trigger_function_not_called_says_to_call_it() -> None:
    @trigger
    async def arrivals(after: str | None) -> AsyncIterator[Event[None]]:
        """Finds nothing."""
        del after
        return
        yield

    with pytest.raises(TypeError, match=r"`trigger=arrivals\(\.\.\.\)`"):
        Dag("late", trigger=arrivals)  # type: ignore[arg-type]


def test_a_plain_poke_runs_on_a_thread_and_is_limited_as_an_async_one() -> None:
    # Decision 489.
    threads: list[bool] = []

    def gives(after: str | None) -> list[Event[int]]:
        threads.append(threading.current_thread() is threading.main_thread())
        return [Event(f"{after}x", 0)]

    # A thread's start takes longer than an async call's: 50 ms a call.
    told, poked = _poking(gives, every_ms=50)
    assert told == ["Nonex", "Nonexx", "Nonexxx"]
    assert poked == [None, None, None]
    assert threads == [False, False, False]

    def blocks(after: str | None) -> list[Event[int]]:
        time.sleep(0.3)
        return [Event(str(after), 0)]

    told, poked = _poking(blocks, calls=1, every_ms=50)
    assert told == []
    assert "PokeTooSlowError" in str(poked[0])


def test_run_trigger_gives_a_plain_pokes_events() -> None:
    @trigger.poke(every=timedelta(milliseconds=50))  # a thread's start: more than 1 ms
    def plain(after: str | None) -> list[Event[int]]:
        return [Event(f"{after}y", 1)]

    assert [e.key for e in run_trigger_for_test(plain, after="a", take=2)] == ["ay", "ayy"]


def test_a_failed_calls_threads_are_waited_for_before_the_next_and_a_stuck_one_ends_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Codex's review of M5.1o: a call stopped past `every` may still hold its thread (blocked
    # in C); the next call ran beside it, and nothing ended the host.
    settled: list[int] = []

    async def stuck() -> bool:
        settled.append(1)
        return False

    monkeypatch.setattr(waiting, "_settled", stuck)

    async def fails(after: str | None) -> list[Event[int]]:
        raise ValueError("not now")

    told: list[str] = []

    async def tell(event: Event[object]) -> None:
        told.append(event.key)

    with pytest.raises(waiting.CallStuckError, match="cancel grace"):
        asyncio.run(run_trigger(fails, {}, {"every_ms": 1}, None, tell, lambda _: None))
    assert settled == [1]

    # Settled: the next call comes; a call with no error isn't waited for.
    async def fine() -> bool:
        settled.append(2)
        return True

    monkeypatch.setattr(waiting, "_settled", fine)
    # Its second report ends the loop: the first failed call was waited for.
    told_keys, _poked = _poking(fails, calls=2)
    assert (told_keys, settled[1:]) == ([], [2])
    settled.clear()
    _poking(lambda after: [Event(f"{after}k", 0)], calls=2, every_ms=50)
    assert settled == []


def test_a_plain_trigger_poke_annotated_as_returning_a_coroutine_is_a_trigger() -> None:
    async def found(after: str | None) -> list[Event[int]]:
        return [Event(f"{after}z", 1)]

    @trigger.poke(every=timedelta(milliseconds=50))
    def wraps_it(after: str | None) -> Coroutine[object, object, list[Event[int]]]:
        return found(after)

    assert [e.key for e in run_trigger_for_test(wraps_it, after="a")] == ["az"]


def test_in_flight_is_in_the_trigger_s_task_and_is_checked() -> None:
    # M5.2h2: up to `in_flight` events on their way to the master; 16 when not said.
    @trigger(in_flight=1)
    async def one_at_a_time(after: str | None) -> AsyncIterator[Event[int]]:
        yield Event("a", 1)

    with Dag("d", trigger=one_at_a_time()) as dag:

        @task
        def reads(key: str) -> str:
            return key

        reads(dag_ctx.event.key)
    shown = dag.model.to_json()
    assert shown["trigger"]["task"]["in_flight"] == 1  # type: ignore[index]
    assert "in_flight" not in _defined()["trigger"]["task"]  # type: ignore[index, operator]
    for wrong in (0, 101, True, 2.0):
        with pytest.raises(TypeError, match="`in_flight` is a whole number from 1 to 100"):

            @trigger(in_flight=wrong)  # type: ignore[arg-type]
            async def wrongly(after: str | None) -> AsyncIterator[Event[int]]:
                yield Event("a", 1)


def _unverified() -> ReceivedEvent[dict[str, int]]:
    return ReceivedEvent(
        "o-1",
        {"n": 1},
        None,
        name="orders.paid",
        federation=None,
        sender=None,
        local=False,
        own=False,
    )


def test_task_context_gives_a_received_events_origin_and_run_dag_refuses_one() -> None:
    """agy's seventh review of M5.4c: the origin was dropped and `dag_ctx.event` said local."""
    from schedr.testing import run_dag  # noqa: PLC0415 (this test's only)

    with task_context(event=_unverified()):
        assert dag_ctx.event.key == "o-1"
        assert dag_ctx.event.name == "orders.paid"
        assert (dag_ctx.event.local, dag_ctx.event.own, dag_ctx.event.verified) == (
            False,
            False,
            False,
        )
    with task_context(event=Event("k")):
        assert dag_ctx.event.local, "an `Event` is posted here"
    with pytest.raises(TypeError, match="task_context"):
        run_dag("unread.py", "refused", event=_unverified())  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]


def test_a_trigger_giving_a_received_event_is_refused_pointing_to_its_event() -> None:
    """agy's seventh review of M5.4c: only a waiting trigger refused one; one yielded went on."""
    from schedr.event_triggers import made_event  # noqa: PLC0415 (this test's only)

    with pytest.raises(TypeError, match=r"`\.event` is a received event's plain `Event`"):
        made_event(_unverified(), "@trigger `t`")
    assert made_event(Event("k"), "@trigger `t`") == Event("k")

    async def told(_message: object, _in_flight: int) -> None:
        pytest.fail("a received event was told as the trigger's own")

    class _Channel:
        tell_event = staticmethod(told)

    with pytest.raises(TypeError, match="ReceivedEvent"):
        asyncio.run(_tell_event(_Channel(), _unverified(), None, 1_000))  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
