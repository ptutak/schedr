"""`EventNamed`: what a DAG file says (decision 354)."""

import typing
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from schedr import (
    Dag,
    Event,
    EventNamed,
    EventSelector,
    Messages,
    ReceivedEvent,
    RunResult,
    TimedOut,
    dag_ctx,
    sensor,
    task,
    trigger,
    wait_for,
)
from schedr._model import registry
from schedr._serialization import decode, encode
from schedr.sensors import NotYet
from schedr.testing import run_trigger
from schedr.types import Json
from schedr_codec.output import CodecError


@task
def ship(event: ReceivedEvent[Json]) -> str:
    """Reads the event."""
    return event.key


@task
def echo(key: str) -> str:
    """Reads a key."""
    return key


@task
def order_of() -> str:
    """An upstream key."""
    return "o-1"


def _wait_task() -> dict[str, Any]:
    (dag,) = registry.take_defined()
    tasks: list[dict[str, Any]] = dag.to_json()["tasks"]
    return next(t for t in tasks if t["kind"] == "wait_for_event")


def test_a_wait_for_an_event_says_its_name_its_key_and_how_long() -> None:
    with Dag("ship"):
        waited = wait_for(EventNamed("paid", key="o-1"), max_wait=timedelta(hours=1))
        ship(waited.on(ReceivedEvent[Json]))
        ship.override(task_id="ship_2")(waited.on(ReceivedEvent))  # the same; typed `[None]`
    shown = _wait_task()
    assert shown["id"] == "wait_for_paid"
    assert shown["event"] == {"name": "paid", "key": {"literal": "o-1"}}
    assert shown["max_wait_ms"] == 3_600_000
    assert [o["name"] for o in shown["outcomes"]] == ["SUCCESS", "TimedOut"]


@pytest.mark.parametrize(
    ("key", "stored"),
    [
        (lambda: None, None),
        (lambda: dag_ctx.run.id, {"ref": {"kind": "dag_ctx", "field": "run_id"}}),
        (lambda: dag_ctx.event.key, {"ref": {"kind": "dag_ctx", "field": "event_key"}}),
    ],
)
def test_its_key_is_any_or_a_reference(key: Any, stored: Any) -> None:
    trigger = EventNamed("seen") if stored and "event_key" in str(stored) else None
    with Dag("ship", trigger=trigger):
        wait_for(EventNamed("paid", key=key())).on(TimedOut) >> echo("x")
    event = _wait_task()["event"]
    assert event.get("key") == stored


def test_a_key_from_an_upstream_output_makes_it_downstream_of_that_task() -> None:
    with Dag("ship"):
        wait_for(EventNamed("paid", key=order_of()))
    (dag,) = registry.take_defined()
    shown = dag.to_json()
    assert {"from": "order_of", "to": "wait_for_paid", "kind": "data"}.items() <= next(
        e for e in shown["edges"] if e["to"] == "wait_for_paid"
    ).items()


@pytest.mark.parametrize(
    ("given", "match"),
    [
        (lambda: EventNamed("no spaces"), "event name `no spaces` contains ` `"),
        (lambda: EventNamed("team:orders"), "event name `team:orders` contains `:`"),
        (lambda: EventNamed("orders."), "event name `orders.` has an empty segment"),
        (lambda: EventNamed("paid", key=""), "1 to 1024 bytes"),
        (lambda: EventNamed("paid", key="a\nb"), "control"),
        (lambda: EventNamed("paid", key="a\u2028b"), "line-separator"),
        (lambda: EventNamed("paid", key="x" * 1025), "1 to 1024 bytes"),
        (lambda: EventNamed("paid", key=5), "a string or a reference"),  # type: ignore[arg-type]
    ],
)
def test_an_event_that_cant_be_one_is_refused(given: Any, match: str) -> None:
    with pytest.raises((TypeError, ValueError), match=match):
        given()


def test_as_a_trigger_it_starts_a_run_per_key_and_takes_no_key() -> None:
    with Dag("ship", trigger=EventNamed("paid")):
        echo(dag_ctx.event.key)
    (dag,) = registry.take_defined()
    assert dag.to_json()["trigger"] == {"kind": "event_named", "event": {"name": "paid"}}
    with (
        pytest.raises(ValueError, match="takes no `key`"),
        Dag("ship", trigger=EventNamed("paid", key="o-1")),
    ):
        pass


def test_the_event_waited_for_reads_as_a_received_event_and_a_made_one_as_an_event() -> None:
    """Decision note 77: two classes, each read exactly; neither is the other."""
    stored = {
        "key": "o-1",
        "data": {"amount": 40},
        "at": {"$datetime": "2026-10-21T08:00:00Z"},
        "name": "paid",
        "federation": None,
        "sender": None,
        "local": True,
        "own": True,
    }
    event = decode(stored, ReceivedEvent[Any])
    assert type(event) is ReceivedEvent
    assert event.event == Event("o-1", {"amount": 40}, datetime(2026, 10, 21, 8, tzinfo=UTC))
    assert type(event.event) is Event
    with pytest.raises(CodecError):
        decode(stored, Event[Any])
    with pytest.raises(CodecError):
        decode({"key": "o-1", "data": 1, "at": None}, ReceivedEvent[Any])
    with pytest.raises(CodecError, match="expected Event"):
        encode(event, Event[Any])


def _sensor_wait_for() -> dict[str, Any]:
    (dag,) = registry.take_defined()
    tasks: list[dict[str, Any]] = dag.to_json()["tasks"]
    return next(t for t in tasks if t["kind"] == "sensor")["wait_for"]


def test_a_sensor_waiting_for_an_event_is_given_it_first() -> None:
    with Dag("ship"):
        # Defined in the DAG: `dag_ctx` gives references there.
        @sensor(wait_for=EventNamed("packed", key=dag_ctx.run.id), timeout=timedelta(seconds=5))
        async def packed(event: ReceivedEvent[Json], least: int) -> int | NotYet:
            return least

        packed(least=2)
    assert _sensor_wait_for() == {
        "event": {"name": "packed", "key": {"ref": {"kind": "dag_ctx", "field": "run_id"}}},
        "param": "event",
        "timeout_ms": 5000,
    }


def test_a_sensor_s_event_key_from_upstream_makes_it_downstream_of_that_task() -> None:
    with Dag("ship"):

        @sensor(wait_for=EventNamed("packed", key=order_of()))
        async def packed(event: ReceivedEvent[Json]) -> str:
            return event.key

        packed()
    (dag,) = registry.take_defined()
    edges = dag.to_json()["edges"]
    assert any(e["from"] == "order_of" and e["to"] == "packed" for e in edges), edges


def test_a_sensor_waiting_for_an_event_takes_an_event_first() -> None:
    with pytest.raises(TypeError, match="annotate it `ReceivedEvent"):

        @sensor(wait_for=EventNamed("packed"))
        async def packed(run: RunResult[int]) -> int:
            return 1


def test_a_trigger_waiting_for_events_is_called_with_each_and_fills_its_event() -> None:
    @trigger(wait_for=EventNamed("paid"))
    async def on_paid(event: ReceivedEvent[Json], least: int) -> Event[int] | None:
        amount = event.data["amount"] if isinstance(event.data, dict) else 0
        return Event(data=amount) if amount >= least else None

    with Dag("ship", trigger=on_paid(least=10)):
        echo(dag_ctx.event.key)
    (dag,) = registry.take_defined()
    shown = dag.to_json()["trigger"]["task"]["wait_for"]
    assert shown == {"event": {"name": "paid"}, "param": "event", "timeout_ms": 600_000}
    at = datetime(2026, 11, 8, 9, tzinfo=UTC)
    (found,) = run_trigger(on_paid(least=10), run=Event("o-1", {"amount": 40}, at))
    assert found == Event("o-1", 40, at), "the event's key and moment"
    assert run_trigger(on_paid(least=10), run=Event("o-2", {"amount": 4}, at)) == []
    with pytest.raises(ValueError, match=r"run=schedr\.Event"):
        run_trigger(on_paid(least=10))


def test_a_trigger_waiting_for_events_takes_no_key() -> None:
    with pytest.raises(TypeError, match="takes no `key`"):

        @trigger(wait_for=EventNamed("paid", key="o-1"))
        async def on_paid(event: ReceivedEvent[Json]) -> Event[int] | None:
            return None


# Decision notes 57, 72 and 74: which events, which messages, and what is handed over.


@pytest.mark.parametrize(
    ("given", "shown"),
    [
        (Messages.TRUSTED, None),
        ([Messages.TRUSTED], None),
        (Messages.ANYONE, ["anyone"]),
        (Messages.OWN, ["own"]),
        (False, []),
        ([], []),
        ("prod-eu", [{"sender": "prod-eu"}]),
        (
            [Messages.OWN, "acme-eu/*", "*/prod-eu"],
            ["own", {"sender": "acme-eu/*"}, {"sender": "*/prod-eu"}],
        ),
        ("acme-eu/prod-eu", [{"sender": "acme-eu/prod-eu"}]),
    ],
)
def test_messages_take_each_form_the_default_left_out(given: Any, shown: Any) -> None:
    event = EventNamed("paid", messages=given).spec.to_json()
    assert event.get("messages") == shown
    assert event["name"] == "paid"


@pytest.mark.parametrize(
    ("given", "says"),
    [
        ("*/*", "write Messages.TRUSTED"),
        ("prod eu", "isn't a sender"),
        ("a/b/c", "isn't a sender"),
        ("*", "isn't a sender"),
        ("acme/", "isn't a sender"),
        (True, "says nothing"),
        ([3], "takes Messages.TRUSTED"),
    ],
)
def test_a_messages_form_that_isnt_one_is_refused_naming_it(given: Any, says: str) -> None:
    with pytest.raises(TypeError, match=says):
        EventNamed("paid", messages=given)


def test_a_prefix_is_whole_segments_ending_with_a_dot_and_excludes_a_name() -> None:
    assert EventNamed(prefix="orders.eu.").spec.to_json() == {"prefix": "orders.eu."}
    assert EventNamed(prefix="orders.").spec.shown == "orders.*"
    with pytest.raises(ValueError, match=r"doesn't end with `\.`"):
        EventNamed(prefix="orders")
    with pytest.raises(ValueError, match="empty"):
        EventNamed(prefix="orders..")
    with pytest.raises(TypeError, match="exactly one"):
        EventNamed("paid", prefix="orders.")
    with pytest.raises(TypeError, match="exactly one"):
        EventNamed()


def test_a_prefix_trigger_and_wait_step_store_it_and_number_their_ids() -> None:
    with Dag("ship", trigger=EventNamed(prefix="orders.", messages=Messages.OWN)):
        ship(wait_for(EventNamed(prefix="payments.")).on(ReceivedEvent))
    (dag,) = registry.take_defined()
    shown = dag.to_json()
    assert shown["trigger"]["event"] == {"prefix": "orders.", "messages": ["own"]}
    waits = [t for t in shown["tasks"] if t["kind"] == "wait_for_event"]
    assert waits[0]["event"] == {"prefix": "payments."}
    assert waits[0]["id"] == "wait_for_payments__"


def test_event_selector_is_another_name_for_event_named() -> None:
    assert EventSelector is EventNamed
    assert EventSelector("paid") == EventNamed("paid")


def test_a_received_event_carries_its_origin_and_a_plain_event_doesnt() -> None:
    stored = {
        "key": "o-1",
        "data": {"amount": 4},
        "at": {"$datetime": "2026-12-02T10:00:00Z"},
        "name": "orders.paid",
        "local": False,
        "own": True,
        "federation": "acme-eu",
        "sender": "prod-eu",
    }
    event = decode(stored, ReceivedEvent[Json])
    assert (event.name, event.federation, event.sender, event.local, event.own) == (
        "orders.paid",
        "acme-eu",
        "prod-eu",
        False,
        True,
    )
    assert event.data == {"amount": 4}
    assert event.verified
    unverified = decode(
        {**stored, "federation": None, "sender": None, "own": False}, ReceivedEvent[Json]
    )
    assert not unverified.verified
    posted = ReceivedEvent(
        "k", None, None, name="orders.paid", federation=None, sender=None, local=True, own=True
    )
    assert posted.verified, "posted here: local"
    assert posted.own, "posted here: from our side"
    # A stamp is all of it or none (decision note 77): a part is refused, never filled in.
    with pytest.raises(CodecError, match="local"):
        decode({"key": "k", "data": 1, "at": None, "sender": "x"}, ReceivedEvent[Json])
    # A trigger's own events are stored as they were: no origin fields (decision note 74).
    assert encode(Event("a", 5), Event[int]) == {"key": "a", "data": 5, "at": None}


def test_a_received_event_is_read_through_aliases_unions_and_lists() -> None:
    """Decision note 77: an ordinary class to the codec, wherever it is reached."""
    stored = {
        "key": "o-1",
        "data": 1,
        "at": {"$datetime": "2026-12-02T10:00:00Z"},
        "name": "orders.paid",
        "sender": "prod-eu",
        "federation": "acme-eu",
        "local": False,
        "own": True,
    }
    for declared in (
        ReceivedEvent[Json],
        ReceivedEvent[Json] | None,
        PaidEvent,
        typing.NewType("Paid", ReceivedEvent[Json]),
    ):
        read = decode(stored, declared)
        assert type(read) is ReceivedEvent, declared
        assert read.sender == "prod-eu", declared
    (item,) = decode([{"key": "a", "data": 1, "at": None}], list[Event[int]])
    assert type(item) is Event
    assert decode(7, Json) == 7, "an alias is read as what it stands for"
    # Either, where a task takes both: the plain one refuses a stamp, the received one needs it.
    either = Event[Json] | ReceivedEvent[Json]
    assert type(decode(stored, either)) is ReceivedEvent
    assert type(decode({"key": "a", "data": 1, "at": None}, either)) is Event


def test_a_wait_steps_value_is_named_by_received_event_not_event() -> None:
    with Dag("ship"):
        waited = wait_for(EventNamed("paid"))
        ship(waited.on(ReceivedEvent))
        ship.override(task_id="ship_2")(waited.on(ReceivedEvent[Json]))
        with pytest.raises(TypeError, match="ReceivedEvent"):
            waited.on(Event)
    (dag,) = registry.take_defined()
    edges = [e for e in dag.to_json()["edges"] if e["from"] == "wait_for_paid"]
    assert {tuple(e.get("on", ())) for e in edges} == {("SUCCESS",)}


def test_run_selector_is_another_name_for_run_of() -> None:
    from schedr import RunOf, RunSelector  # noqa: PLC0415 (this test's names only)

    assert RunSelector is RunOf


def test_a_waiting_function_takes_its_event_as_a_received_event() -> None:
    """Decision note 77: what it is given, `ReceivedEvent`; `Event` is refused, naming it."""

    @sensor(wait_for=EventNamed("labelled"))
    async def as_received(event: ReceivedEvent[Json]) -> bool | NotYet:
        return event.local

    @trigger(wait_for=EventNamed(prefix="orders."))
    async def from_orders(event: ReceivedEvent[Json]) -> Event[Json] | None:
        return event.event

    assert as_received.fn is not None
    assert from_orders is not None
    for annotation in ("Event[Json]", "str"):
        namespace: dict[str, Any] = {}
        exec(
            f"async def wrong(event: {annotation}) -> bool: return True",
            {"Event": Event, "Json": Json},
            namespace,
        )
        with pytest.raises(TypeError, match="annotate it `ReceivedEvent"):
            sensor(wait_for=EventNamed("labelled"))(namespace["wrong"])


def test_messages_from_an_iterator_are_refused_and_a_list_is_kept_as_given() -> None:
    """agy's review of M5.4c: an iterator was read up once and took nothing after."""
    with pytest.raises(TypeError, match="a list of them or False"):
        EventNamed("paid", messages=iter([Messages.ANYONE]))  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    forms: list[Messages | str] = [Messages.OWN]
    event = EventNamed("paid", messages=forms)
    forms.append(Messages.ANYONE)
    assert event.spec.to_json()["messages"] == ["own"]


type PaidEvent = ReceivedEvent[Json]


def test_a_json_parameter_takes_a_json_output() -> None:
    """agy's third review of M5.4c: rewriting annotations expanded `Json` and refused it."""

    @task
    def made() -> Json:
        return 1

    @task
    def used(value: Json) -> None:
        del value

    with Dag("json_flows"):
        used(made())
    registry.take_defined()


def _stamped(*, local: bool) -> ReceivedEvent[Json]:
    return ReceivedEvent(
        "o-1",
        {"n": 1},
        None,
        name="orders.paid",
        federation=None,
        sender=None,
        local=local,
        own=local,
    )


def test_a_received_event_passes_on_whole_and_its_event_plain() -> None:
    """Decision note 77: a `ReceivedEvent` is written and read back with its whole stamp, so an
    unverified one stays unverified; `.event` is the plain `Event`, claiming no origin."""
    for declared in (ReceivedEvent[Json], ReceivedEvent[Json] | None):
        read = decode(encode(_stamped(local=False), declared), declared)
        assert type(read) is ReceivedEvent, declared
        assert (read.local, read.own, read.verified) == (False, False, False), declared
    plain = decode(encode(_stamped(local=False).event, Event[Json]), Event[Json])
    assert type(plain) is Event
    assert plain == Event("o-1", {"n": 1})


def test_the_schemas_of_the_two_classes_each_take_only_their_own() -> None:
    """agy's fifth review of M5.4c: what `encode` writes fits its class's schema; the other
    class's shape, and half a stamp, don't."""
    from jsonschema import Draft202012Validator  # noqa: PLC0415 (this test's only)

    from schedr_codec.schema import json_schema  # noqa: PLC0415 (this test's only)

    plain = Draft202012Validator(json_schema(Event[Json]))
    received = Draft202012Validator(json_schema(ReceivedEvent[Json]))
    stamped = encode(_stamped(local=False), ReceivedEvent[Json])
    assert received.is_valid(stamped)
    assert not plain.is_valid(stamped)
    assert plain.is_valid(encode(Event("a", {"n": 1}), Event[Json]))
    assert not received.is_valid({**encode(Event("a", 1), Event[Json]), "sender": "prod-eu"})


@task
def _audit(name: str | None, sender: str | None) -> None:
    del name, sender


@task
def _made() -> Event[int]:
    return Event("k", 1)


@task
def _needs_stamp(event: ReceivedEvent[Json]) -> bool:
    return event.verified


@task
def _takes_event(event: Event[Json]) -> None:
    del event


@task
def _takes_either(event: Event[Json] | ReceivedEvent[Json]) -> None:
    del event


def test_a_dag_reads_a_waits_stamp_and_keeps_the_two_classes_apart() -> None:
    """Decision note 77: a wait's output is a `ReceivedEvent`, its stamp fields referenced; it
    fits a `ReceivedEvent` parameter or one taking either, not an `Event` one; an `Event` a task
    makes fits no `ReceivedEvent` parameter."""
    with Dag("audits"):
        waited = wait_for(EventNamed(prefix="orders.", messages=Messages.ANYONE)).on(
            ReceivedEvent[Json]
        )
        _audit(waited.name, waited.sender)
        _needs_stamp(waited)
        _takes_either(waited)
    registry.take_defined()
    with pytest.raises(TypeError, match="_takes_event"), Dag("plain_only"):
        _takes_event(wait_for(EventNamed("paid")).on(ReceivedEvent[Json]))
    registry.take_defined()
    with pytest.raises(TypeError, match="_needs_stamp"), Dag("unstamped"):
        _needs_stamp(_made())
    registry.take_defined()


def test_testing_a_prefix_trigger_needs_the_name_it_matched() -> None:
    """agy's seventh review of M5.4c: a plain `Event` was given with no name."""

    @trigger(wait_for=EventNamed(prefix="orders."))
    async def named(event: ReceivedEvent[Json]) -> Event[str] | None:
        return Event(data=event.name)

    with pytest.raises(ValueError, match="ReceivedEvent"):
        run_trigger(named, run=Event("o-1"))
    given = ReceivedEvent(
        "o-1", None, None, name="orders.paid", federation=None, sender=None, local=True, own=True
    )
    (found,) = run_trigger(named, run=given)
    assert found.data == "orders.paid"


@pytest.mark.parametrize(
    ("local", "own", "federation", "sender"),
    [
        (True, False, None, None),
        (True, True, "acme-eu", "prod-eu"),
        (False, True, "acme-eu", None),
        (False, False, None, "prod-eu"),
    ],
)
def test_a_received_event_refuses_an_origin_no_delivery_gives(
    local: bool, own: bool, federation: str | None, sender: str | None
) -> None:
    """Decision note 75, kept by the class (agy's seventh review of M5.4c)."""
    with pytest.raises(ValueError, match="event `k`"):
        ReceivedEvent(
            "k", None, None, name="n", federation=federation, sender=sender, local=local, own=own
        )
