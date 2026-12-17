"""Parcels: what a DAG file says (decision 549, M5.5d's Python API)."""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from schedr import (
    NOT_YET,
    Contact,
    Dag,
    Delivered,
    Depot,
    NotYet,
    Parcel,
    ParcelReader,
    PartlyRead,
    Read,
    ReadBy,
    ReceivedParcel,
    Refused,
    TimedOut,
    dag_ctx,
    secrets,
    sensor,
    task,
    trigger,
    wait_for,
)
from schedr._model.parcels import READER_MOST
from schedr.api import ApiError, Client
from schedr.testing import task_context
from schedr.types import Json

# One per name in this process (decision note 105): each test reads its own.
ORDERS = Depot("orders", read=ReadBy.AT_LEAST_ONE)
INVOICES = Depot("invoices")
RETURNS = Depot("returns")
ORDERS_LINE = next(
    number
    for number, line in enumerate(Path(__file__).read_text().splitlines(), 1)
    if line.startswith("ORDERS = Depot(")
)


@task
def store(parcel: ReceivedParcel[Json]) -> None:
    """Takes a Parcel."""


@task
def after() -> None:
    """Runs after a Parcel."""


@task
def told(sent: Refused) -> None:
    """Takes a refused Parcel's outcome."""


@task
def note(sent: Read) -> None:
    """Takes a read Parcel's outcome."""


def model(dag: Dag) -> dict[str, Any]:
    """The DAG's JSON."""
    assert dag.model is not None
    return dag.model.to_json()


def test_a_depots_reader_as_trigger_and_a_parcel_with_its_replies(validate: Any) -> None:
    with Dag("intake", trigger=ORDERS.parcels("acme-us/*", all=True, most=10)) as dag:
        sent = Parcel(to=Contact("billing"), depot="invoices", data={"a": 1}, wait_for=Read)
        answer = wait_for(sent.replies())
        store(answer.on(ReceivedParcel))
        note(sent.on(Read))
        Parcel(reply_to=answer.on(ReceivedParcel), data=2)
    json = model(dag)
    validate("Dag", json)
    assert json["trigger"] == {"kind": "parcels", "depot": "orders"}
    [depot] = json["depots"]
    assert depot["name"] == "orders"
    assert depot["read_by"] == "at_least_one"
    assert depot["declared"]["file"].endswith("test_parcels.py")
    assert depot["declared"]["line"] == ORDERS_LINE
    assert depot["reader"] == {"senders": ["acme-us/*"], "all": True, "most": 10}
    assert json["replies"] == [{"parcel": "parcel_invoices", "reader": {"most": 1000}}]
    tasks = {t["id"]: t for t in json["tasks"]}
    assert tasks["parcel_invoices"]["address"] == {
        "to": {"to": {"contact": "billing"}, "depot": "invoices"}
    }
    assert [o["name"] for o in tasks["parcel_invoices"]["outcomes"]] == [
        "Read",
        "PartlyRead",
        "Refused",
        "TimedOut",
    ]
    assert tasks["parcel_invoices_replies"]["reader"] == {"replies": "parcel_invoices"}
    assert tasks["reply"]["address"]["reply_to"]["ref"]["task"] == "parcel_invoices_replies"


def test_a_parcel_waiting_for_delivered_ends_delivered_or_timed_out(validate: Any) -> None:
    with Dag("send") as dag:
        sent = Parcel(to="acme-eu/prod-eu", depot="orders", data=1, key="o-1")
        with pytest.raises(TypeError, match="isn't one of its outcomes"):
            note(sent.on(Read))
        sent.on(Delivered)
        sent.on(TimedOut)
    json = model(dag)
    validate("Dag", json)
    [parcel] = json["tasks"]
    assert parcel["address"] == {"to": {"to": {"address": "acme-eu/prod-eu"}, "depot": "orders"}}
    assert parcel["key"] == {"literal": "o-1"}
    assert "wait_for" not in parcel
    assert [o["name"] for o in parcel["outcomes"]] == ["Delivered", "TimedOut"]
    assert PartlyRead.__name__ == "PartlyRead"


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        ({"data": 1}, "give `to=` and `depot=`"),
        ({"data": 1, "to": "a/b"}, "give `to=` and `depot=`"),
        ({"data": 1, "to": "a/b", "depot": "d", "reply_to": "x"}, "give `reply_to` alone"),
        ({"data": 1, "to": "acme-eu/*", "depot": "d"}, "no wildcard"),
        ({"data": 1, "to": 3, "depot": "d"}, "a Contact or a reference"),
        ({"data": 1, "to": "a/b", "depot": "d*"}, "depot `d\\*`"),
        ({"data": 1, "to": "a/b", "depot": "d", "key": 3}, "`key` is a string"),
        ({"data": 1, "to": "a/b", "depot": "d", "wait_for": TimedOut}, "Delivered or Read"),
    ],
)
def test_a_parcel_is_addressed_or_a_reply(arguments: dict[str, Any], message: str) -> None:
    with Dag("bad"), pytest.raises(TypeError, match=message):
        Parcel(**arguments)


def test_a_depot_declared_again_alike_passes_and_read_otherwise_names_both() -> None:
    """Decision note 121: a depot's declarations may be several, read alike."""
    assert Depot("orders", read=ReadBy.AT_LEAST_ONE).name == ORDERS.name
    otherwise = rf"Depot `orders` is declared read at_least_one at .*:{ORDERS_LINE} and read all"
    with pytest.raises(ValueError, match=otherwise):
        Depot("orders")


def test_a_contact_and_a_depot_and_a_sender_are_checked() -> None:
    with pytest.raises(TypeError, match="contact's name"):
        Contact("bill ing")
    with pytest.raises(TypeError, match="depot `a b`"):
        Depot("a b")
    with pytest.raises(TypeError, match="a sender is"):
        RETURNS.parcels("prod-us")
    with pytest.raises(TypeError, match="give the senders"):
        RETURNS.parcels([])
    with pytest.raises(TypeError, match="`most` is a whole number"):
        RETURNS.parcels("*/*", most=0)


def test_a_dag_reads_a_depot_through_one_reader() -> None:
    def trigger_and_wait() -> None:
        with Dag("twice", trigger=RETURNS.parcels("*/*")):
            wait_for(RETURNS.parcels("acme-us/*"))

    def two_waits() -> None:
        with Dag("twice_2"):
            wait_for(INVOICES.parcels("*/*"))
            wait_for(INVOICES.parcels("*/*"))

    by_both = "reads depot `returns` twice: by step `wait_for_returns` and by the trigger"
    with pytest.raises(ValueError, match=by_both):
        trigger_and_wait()
    with pytest.raises(ValueError, match="reads depot `invoices` twice: by step `wait_for_inv"):
        two_waits()


@task
def finish() -> None:
    """Settles what was taken."""


def test_settled_by_comes_after_the_readers_use(validate: Any) -> None:
    with Dag("settled") as dag:
        done = finish()
        waited = wait_for(INVOICES.parcels("*/*", settled_by=done))
        waited >> done
    json = model(dag)
    validate("Dag", json)
    assert json["depots"][0]["reader"]["settled_by"] == "finish"

    def settled_before() -> None:
        with Dag("early"):
            before = finish()
            waited = wait_for(INVOICES.parcels("*/*", settled_by=before))
            before >> waited

    with pytest.raises(ValueError, match="doesn't come after `wait_for_invoices`"):
        settled_before()
    with pytest.raises(TypeError, match="`settled_by` is a step"):
        INVOICES.parcels("*/*", settled_by="finish")


def test_replies_start_no_runs() -> None:
    with pytest.raises(ValueError, match="can't start runs"):
        ParcelReader((), replies_of="send").to_model()


@task(parcels=ORDERS.parcels("acme-us/*"))
def take(parcel: ReceivedParcel[Json], factor: int) -> None:
    """Takes one Parcel and an argument."""


@task(parcels=INVOICES.parcels("*/*", all=True, most=5))
def take_all(parcels: list[ReceivedParcel[Json]]) -> None:
    """Takes up to five."""


def test_a_task_takes_its_readers_parcels_as_its_first_parameter(validate: Any) -> None:
    with Dag("takes") as dag:
        take(2)
        take_all()
    json = model(dag)
    validate("Dag", json)
    tasks = {t["id"]: t for t in json["tasks"]}
    assert tasks["take"]["parcels"] == {"reader": {"depot": "orders"}, "param": "parcel"}
    assert list(tasks["take"]["arguments"]) == ["factor"]
    assert tasks["take_all"]["parcels"] == {"reader": {"depot": "invoices"}, "param": "parcels"}
    assert [d["name"] for d in json["depots"]] == ["orders", "invoices"]


def test_a_tasks_parcels_parameter_is_annotated_as_what_it_gets() -> None:
    with pytest.raises(TypeError, match=r"annotate it `ReceivedParcel\[\.\.\.\]`"):

        @task(parcels=ORDERS.parcels("*/*"))
        def wrong(parcel: int) -> None: ...

    with pytest.raises(TypeError, match=r"annotate it `list\[ReceivedParcel\[\.\.\.\]\]`"):

        @task(parcels=ORDERS.parcels("*/*", all=True))
        def one(parcel: ReceivedParcel[Json]) -> None: ...

    with pytest.raises(TypeError, match="takes a Parcels reader"):
        task(parcels="orders")  # type: ignore[call-overload]


def test_a_task_taking_parcels_isnt_mapped() -> None:
    def mapped() -> None:
        with Dag("mapped"):
            take.partial().expand(factor=[1, 2])

    with pytest.raises(TypeError, match="can't be mapped for now"):
        mapped()


@sensor(wait_for=RETURNS.parcels("acme-us/*"))
async def check(parcel: ReceivedParcel[Json]) -> int | NotYet:
    """Looks at a Parcel; NOT_YET returns it unread."""
    return NOT_YET


def test_a_sensor_is_handed_its_readers_parcels(validate: Any) -> None:
    with Dag("sensed") as dag:
        check()
    json = model(dag)
    validate("Dag", json)
    [sensed] = json["tasks"]
    assert sensed["wait_for"] == {"parcels": {"depot": "returns"}, "param": "parcel"}
    assert json["depots"][0]["reader"]["senders"] == ["acme-us/*"]


def test_a_trigger_function_reads_no_depot() -> None:
    """DN114: a call is neither a step nor a run, so nothing would settle its Parcel; the
    Parcels trigger starts a run per Parcel instead."""
    with pytest.raises(TypeError, match=r"doesn't read a depot: give the DAG `trigger=depot"):
        trigger(wait_for=INVOICES.parcels("*/*"))


def test_a_task_with_parcels_takes_max_wait_and_no_other_task_does(validate: Any) -> None:
    """DN114: `max_wait` is how long a task with `parcels=` waits for them; a plain task has
    none, given directly or by `.override()`."""

    @task(parcels=ORDERS.parcels("acme-us/*"), max_wait=timedelta(minutes=5))
    def waits(parcel: ReceivedParcel[Json]) -> None:
        del parcel

    with Dag("waiting") as dag:
        waits()
    json = model(dag)
    validate("Dag", json)
    assert json["tasks"][0]["parcels"]["max_wait_ms"] == 300_000

    @task
    def plain() -> None: ...

    with pytest.raises(TypeError, match=r"only a wait step, or a task with `parcels=`"):
        task(max_wait=timedelta(minutes=5))
    with pytest.raises(TypeError, match=r"only a wait step, or a task with `parcels=`"):
        plain.override(max_wait=timedelta(minutes=5))


def test_a_parcels_wait_and_node_take_max_wait_as_wait_steps_do(validate: Any) -> None:
    """agy's review of M5.5d2: `max_wait` on `wait_for(reader)` and on `Parcel(...)`, given or
    from `StepDefaults`, is carried as a wait step's (no `timeout`); none at or below zero."""
    from schedr import StepDefaults  # noqa: PLC0415 (this test's names only)

    waits = Depot("waits")
    defaults = StepDefaults(timeout=timedelta(seconds=99))
    with Dag("waiting", defaults=defaults) as dag:
        wait_for(waits.parcels("*/*"), max_wait=timedelta(seconds=15), task_id="w")
        Parcel(to="acme/eu", depot="inbox", data=1, max_wait=timedelta(seconds=20), task_id="p")
    json = model(dag)
    validate("Dag", json)
    tasks = {t["id"]: t for t in json["tasks"]}
    for task_id, ms in (("w", 15_000), ("p", 20_000)):
        assert tasks[task_id]["max_wait_ms"] == ms, tasks[task_id]
        assert tasks[task_id]["settings"].get("timeout_ms") is None, tasks[task_id]
    with pytest.raises(TypeError, match="`max_wait` must be more than zero"), Dag("zero"):
        wait_for(waits.parcels("*/*"), max_wait=timedelta(0))


def test_overriding_a_task_with_parcels_keeps_its_reader() -> None:
    """agy's review of M5.5d2: `.override(...)` kept no reader, and refused `max_wait`."""

    @task(parcels=ORDERS.parcels("acme/*"))
    def take(parcel: ReceivedParcel[Json]) -> None:
        del parcel

    again = take.override(retries=2, max_wait=timedelta(seconds=30))
    with Dag("overridden") as dag:
        again()
    [taken] = model(dag)["tasks"]
    assert taken["parcels"]["reader"] == {"depot": "orders"}
    assert taken["parcels"]["max_wait_ms"] == 30_000


def test_a_parcels_triggers_in_reply_to_is_a_parcel_id() -> None:
    """agy's review of M5.5d2: an `in_reply_to` is a Parcel ID, refused at definition else."""
    keyed = Depot("keyed")
    with (
        pytest.raises(TypeError, match="isn't a Parcel ID"),
        Dag("trigger_id", trigger=keyed.parcels("*/*", in_reply_to="order-42")),
    ):
        pass


def test_a_literal_parcel_id_is_written_as_stored() -> None:
    """agy's second review of M5.5d2: an upper-case ID is stored lower-case, hyphenated, as
    Parcels' IDs are (on SQLite another form matched nothing); a `Parcel` node's is checked."""
    upper = "0193A000-0000-7000-8000-0000000000FF"
    lower = upper.lower()
    canonical = Depot("canonical")
    with Dag("canonical_id", trigger=canonical.parcels("*/*", in_reply_to=upper)) as dag:
        pass
    reader = model(dag)["depots"][0]["reader"]
    assert reader["in_reply_to"] == {"literal": lower}
    with Dag("node_id") as sending:
        Parcel(to="acme/eu", depot="inbox", data=1, in_reply_to=upper.replace("-", ""))
    assert model(sending)["tasks"][0]["in_reply_to"] == {"literal": lower}
    with pytest.raises(TypeError, match="isn't a Parcel ID"), Dag("node_bad"):
        Parcel(to="acme/eu", depot="inbox", data=1, in_reply_to="order-42")


def test_a_steps_reader_key_isnt_empty() -> None:
    """agy's third review of M5.5d2: as the run reads it, an empty key would fail every run."""
    empty = Depot("empty_key")
    with pytest.raises(ValueError, match="can't be empty"), Dag("empty_key"):
        wait_for(empty.parcels("*/*", key=""))


def test_a_script_takes_its_readers_parcels(validate: Any) -> None:
    """`parcels/depots/uses`: a script operator's reader, its Parcels read by `schedr-ctx parcels
    list`; `max_wait` only with one."""
    from schedr import ScriptOperator  # noqa: PLC0415 (this test alone)

    scripted = Depot("scripted")
    with Dag("script_parcels") as dag:
        ScriptOperator("load", "etl:schedr.toml#load", parcels=scripted.parcels("*/*"))
    json = model(dag)
    assert json["tasks"][0]["parcels"]["reader"] == {"depot": "scripted"}
    validate("Dag", json)
    with pytest.raises(TypeError, match="only a script with `parcels=`"), Dag("script_wait"):
        ScriptOperator("load", "etl:schedr.toml#load", max_wait=timedelta(minutes=1))


def test_a_parcels_triggers_run_reads_its_parcel_as_its_event(validate: Any) -> None:
    # One run per Parcel its trigger takes, the Parcel the run's event's data: a task takes it
    # as a ReceivedParcel, and a reply answers it.
    with Dag("answer", trigger=RETURNS.parcels("*/*")) as dag:
        parcel = dag_ctx.event.data
        store(parcel)
        Parcel(reply_to=parcel, data="seen")
    json = model(dag)
    validate("Dag", json)
    tasks = {t["id"]: t for t in json["tasks"]}
    event = {"ref": {"kind": "dag_ctx", "field": "event_data"}}
    assert tasks["store"]["arguments"]["parcel"] == event
    assert tasks["reply"]["address"]["reply_to"] == event


def test_a_reply_boxs_reader_comes_after_its_parcel_once_it_has_its_value(validate: Any) -> None:
    # The master refuses a reader of replies not after its Parcel: `wait_for(sent.replies())`
    # orders itself after it, on its values (not `TimedOut`, as a plain `>>`).
    with Dag("ordered") as dag:
        sent = Parcel(to="acme-eu/prod-eu", depot="orders", data=1)
        wait_for(sent.replies())
    json = model(dag)
    validate("Dag", json)
    assert {
        "from": "parcel_orders",
        "to": "parcel_orders_replies",
        "kind": "order",
        "on": ["Delivered"],
    } in json["edges"]


def test_a_triggers_reader_key_isnt_empty() -> None:
    """agy's review of M5.5d1 and d3: an empty key on a trigger's reader would match no Parcel."""
    empty = Depot("empty_trigger_key")
    with (
        pytest.raises(ValueError, match="can't be empty"),
        Dag("empty_trigger_key", trigger=empty.parcels("*/*", key="")),
    ):
        pass


def test_what_the_master_refuses_is_refused_at_definition() -> None:
    """agy's review of M5.5d1 and d3: a reader's `most` over its limit, a reply's `in_reply_to`
    beside its `reply_to`, a sensor waiting on replies: refused here, not only by the master."""
    orders = Depot("defined_orders")
    with pytest.raises(TypeError, match="`most` is a whole number from 1"):
        orders.parcels("*/*", all=True, most=READER_MOST + 1)
    with pytest.raises(TypeError, match="give only that"), Dag("reply_twice"):
        Parcel(
            reply_to="0193a000-0000-7000-8000-000000000001",
            data=1,
            in_reply_to="0193a000-0000-7000-8000-000000000002",
        )
    with Dag("sensor_on_replies"):
        sent = Parcel(to="acme/eu", depot="inbox", data=1)

        @sensor(wait_for=sent.replies())
        async def waits(parcel: ReceivedParcel[int]) -> None:
            pass

        with pytest.raises(TypeError, match="reads a depot"):
            waits()


def test_a_helper_declaring_a_depot_twice_with_two_rules_is_refused() -> None:
    """agy's review of M5.5d1 and d3: one place, two read rules, is two declarations."""

    def depot(read: ReadBy) -> Depot:
        return Depot("helper_made", read=read)

    depot(ReadBy.ALL)
    depot(ReadBy.ALL)
    with pytest.raises(ValueError, match=r"read all at .* and read at_least_one at"):
        depot(ReadBy.AT_LEAST_ONE)


def test_a_bad_literal_key_is_refused_at_definition() -> None:
    """agy's second review of M5.5d1 and d3: a reader's or a Parcel node's literal key breaking a
    Parcel key's rules is refused here, as an event's is."""
    orders = Depot("bad_key_orders")
    with pytest.raises(ValueError, match="1 to 1024 bytes"), Dag("bad_reader_key"):
        wait_for(orders.parcels("*/*", key="a\x01b"))
    with pytest.raises(TypeError, match="1 to 1024 bytes"), Dag("bad_node_key"):
        Parcel(to="acme/eu", depot="inbox", data=1, key="x" * 1025)


def test_a_parcels_annotations_are_texts_or_references(validate: Any) -> None:
    """Decision 556: for programs on the bus; each a literal string or from upstream."""
    with Dag("send") as dag:
        sent = Parcel(to="a/b", depot="d", data=1)
        got = wait_for(sent.replies()).on(ReceivedParcel)
        Parcel(reply_to=got, data=2, annotations={"trace.id": got.id, "by": "etl"}, task_id="back")
    json = model(dag)
    validate("Dag", json)
    back = next(t for t in json["tasks"] if t["id"] == "back")
    assert back["annotations"]["by"] == {"literal": "etl"}
    assert "ref" in back["annotations"]["trace.id"]
    assert any(e["to"] == "back" for e in json["edges"])


@pytest.mark.parametrize(
    ("annotations", "message"),
    [
        ({f"k{i}": "" for i in range(33)}, "33 annotations, over the 32 allowed"),
        ({"a b": ""}, "annotation `a b`: event name"),
        ({"a": 3}, "annotation `a` is a string or a reference, got 3"),
        ({"a": "x" * 1025}, "annotation `a`: its value is 1025 bytes, over the 1024"),
        ({"a": "x\0"}, "a string containing NUL"),
        # agy's review of R1.5.2n: what the master refuses, refused where it is written.
        ({3: "x"}, "annotation `3`: its name is a string"),
        (["a=b"], "annotations are a mapping"),
        ([], "annotations are a mapping"),
    ],
)
def test_a_parcels_annotation_over_a_limit_is_refused(annotations: Any, message: str) -> None:
    with Dag("bad"), pytest.raises(TypeError, match=message):
        Parcel(to="a/b", depot="d", data=1, annotations=annotations)


def test_a_parcels_annotation_is_no_secret_or_list() -> None:
    """agy's review of R1.5.2n: the master refuses them; here they are refused as written."""
    with Dag("bad"):
        for given in ([dag_ctx.run.id], {"x": dag_ctx.run.id}, secrets["db"]["pw"]):
            with pytest.raises(TypeError, match="annotation `a` is a string or a reference to one"):
                Parcel(to="a/b", depot="d", data=1, annotations={"a": given})


def test_a_parcel_waiting_for_read_may_end_refused(validate: Any) -> None:
    """Decision 557: refused is an answer, grey and routable, its reason at hand."""
    with Dag("send") as dag:
        sent = Parcel(to="a/b", depot="d", data=1, wait_for=Read)
        told(sent.on(Refused))
    json = model(dag)
    validate("Dag", json)
    tasks = {t["id"]: t for t in json["tasks"]}
    names = [o["name"] for o in tasks["parcel_d"]["outcomes"]]
    assert names == ["Read", "PartlyRead", "Refused", "TimedOut"]
    # A plain `>>`, and its replies' reader, run once it was read, not refused or out of time.
    with Dag("after") as dag:
        sent = Parcel(to="a/b", depot="d", data=1, wait_for=Read)
        wait_for(sent.replies())
        sent >> after()
    plain = [e["on"] for e in model(dag)["edges"]]
    assert plain == [["Read", "PartlyRead"], ["Read", "PartlyRead"]]
    with Dag("delivered"), pytest.raises(TypeError, match="isn't one of its outcomes"):
        Parcel(to="a/b", depot="d", data=1).on(Refused)


def test_a_task_refuses_a_parcel_with_a_reason() -> None:
    received = ReceivedParcel(
        id="0193a000-0000-7000-8000-000000000001",
        sender="acme-us/prod-us",
        depot="orders",
        key=None,
        in_reply_to=None,
        data={"n": 1},
        received_at=datetime(2026, 12, 8, tzinfo=UTC),
    )
    with task_context() as values:
        received.refuse("no such customer")
        asyncio.run(received.arefuse("twice"))
        for reason in ("", " ", "x" * 201, "a\nb"):
            with pytest.raises(ApiError, match="reason"):
                received.refuse(reason)
    assert [r["reason"] for r in values.refused_parcels] == ["no such customer", "twice"]
    assert values.refused_parcels[0]["id"] == received.id


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ({"id": "order-1", "reason": "no"}, "not a Parcel's ID"),
        ({"reason": "no"}, "a Parcel's `id`"),
        ({"id": "0193a000-0000-7000-8000-000000000001", "reason": "no", "sender": 3}, "`sender`"),
        ({"id": "0193a000-0000-7000-8000-000000000001", "reason": "no", "why": 1}, "the refusal"),
    ],
)
def test_a_task_context_checks_a_refusal_as_the_master_does(body: Json, message: str) -> None:
    """agy's review of R1.5.2o: a test passed what the master refuses."""
    with task_context(), pytest.raises(ApiError, match=message):
        Client().request("POST", "/api/v1/parcels/refusals", json=body)


def test_a_task_context_has_the_masters_parcel_routes_only() -> None:
    with task_context(), pytest.raises(ApiError, match="isn't open to tasks"):
        Client().request("POST", "/api/v1/parcels/other", json={})
