"""How type checkers read a DAG body (decision 57): checked by mypy and basedpyright, not run.

Every line must type-check, except those marked with an ignore comment: each of those must
be reported (mypy's `warn_unused_ignores`, basedpyright's unnecessary-ignore rule), so a
check that stops catching a mistake fails `make lint`.
"""

# The tasks here are signatures only: their bodies don't use their parameters.
# pyright: reportUnusedParameter=false

from collections.abc import AsyncIterator, Coroutine, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta

from schedr import (
    NOT_YET,
    Chosen,
    CommandOperator,
    Dag,
    Data,
    DefaultOutcome,
    Done,
    EmptyOperator,
    Event,
    EventNamed,
    EventSelector,
    Messages,
    NotYet,
    Outcome,
    Parcel,
    PartlyRead,
    Read,
    ReceivedEvent,
    Refused,
    RunOf,
    RunSelector,
    Task,
    TimedOut,
    at_least,
    branch,
    chain,
    connection,
    dag_ctx,
    first_of,
    group,
    on,
    secrets,
    sensor,
    task,
    task_ctx,
    text,
    trigger,
    wait_for,
)
from schedr.connections import HTTP, SQL, SSH
from schedr.event_triggers import TriggerFunction
from schedr.types import Json, ProcessResult


@dataclass
class Row:
    id: str


class Rows(Data, frozen=True):
    rows: list[Row]


class Unavailable(Data, frozen=True):
    reason: str


@dataclass
class Plain:
    n: int


@dataclass
class PlainOther:
    n: int


class Check(Outcome):
    CHANGED = 0
    UNCHANGED = 3


class Other(Outcome):
    X = 0


@task
def extract() -> list[Row]:
    return []


@task
def load(rows: list[Row]) -> int:
    return len(rows)


@task
def fetch() -> Rows | Unavailable:
    return Unavailable("down")


@task
def use_rows(rows: Rows | None) -> None: ...


@task
def heard(end: Read | PartlyRead | Refused | TimedOut) -> None: ...


with Dag("parcels"):
    asked = Parcel(to="a/b", depot="d", data=1, wait_for=Read)
    heard(asked.on(Read, PartlyRead, Refused, TimedOut))


@task
def outage(down: Unavailable) -> None: ...


@task
def plain_fetch() -> Plain | PlainOther:
    return Plain(1)


@task
def plain_use(p: Plain) -> None: ...


@task
def check() -> Check:
    return Check.CHANGED


@task
def react(c: Check) -> None: ...


@task
def wants_int(n: int) -> None: ...


@task
def wants_str(s: str) -> None: ...


@task
def wants_time(t: datetime) -> None: ...


@task
def side_effect() -> None: ...


@task
def check_n(n: int) -> Check:
    return Check.CHANGED


@task
def fetch_n(n: int) -> Rows | Unavailable:
    return Rows([])


with Dag("typed"):
    rows = extract()
    count = load(rows)
    wants_int(count)
    wants_str(rows[0].id)
    wants_int(rows)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]

    fetched = fetch()
    use_rows(fetched.on(Rows))
    use_rows(fetched.on(Rows, Unavailable))  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    outage(fetched.on(Unavailable))
    outage(fetched.on(Rows))  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    gate: Done = fetched.on(None)
    fetched.on(Rows) >> side_effect()

    plain_use(on(plain_fetch(), Plain))

    react(check().outcome)
    react(check())
    finished: Done = check().on(Check.CHANGED)
    finished >> EmptyOperator("after")

    probe = CommandOperator("probe", "exit 0", outcomes=Check)
    react(probe.outcome)
    probe.on(Check.CHANGED) >> EmptyOperator("changed")
    probe.on(Other.X)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    result: ProcessResult = probe.on(Check.UNCHANGED)
    wants_str(probe.stdout)
    plain = CommandOperator("plain", "true")
    default: DefaultOutcome = plain.outcome
    react(plain.outcome)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]

    # A mapped task's output: each element narrowed like a task's output.
    fetched_each = fetch_n.expand(n=[1, 2])
    each_rows: list[Rows] = fetched_each.on(Rows)
    each_either: list[Rows | Unavailable] = fetched_each.on(Rows, Unavailable)
    each_gate: list[Done] = fetched_each.on(None)
    checked_each = check_n.expand(n=[1, 2])
    each_changed: list[Done] = checked_each.on(Check.CHANGED)
    checked_each.on(Other.X)  # type: ignore[call-overload]  # pyright: ignore[reportArgumentType,reportCallIssue]

    done: Done = side_effect()
    done >> side_effect()
    side_effect() >> done
    rows >> done
    count >> plain
    chain(rows, count)

    @branch
    def pick() -> list[Task]:
        return [done]

    chosen: Chosen = pick()
    count >> chosen
    chosen >> [done, plain]

    wants_time(dag_ctx.run.planned_for)
    wants_str(dag_ctx.run.id)
    wants_str(dag_ctx.dag_id)
    wants_int(dag_ctx.run.since)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]

    Rows(["x"])  # type: ignore[list-item]  # pyright: ignore[reportArgumentType]

with Dag("grouped"):
    first = side_effect()
    with group("loading") as loading:
        rows_in_group = extract()
        load(rows_in_group)
    first >> loading >> side_effect()
    rows_in_group >> loading
    loading >> EmptyOperator("after_load")
    with group("more") as more:
        side_effect()
    loading >> more


@task(retries=1)
def side_with_options() -> None: ...


@task(retries=1)
def counted() -> int:
    return 1


with Dag("decorated"):
    marked: Done = side_with_options()
    wants_int(counted())
    wants_str(counted())  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]


@dataclass
class TypedParams:
    region: str = "eu"


with Dag("with_params", params=TypedParams):
    # A field is untyped (as an output's path, so strict checkers flag it as Any); the call is
    # typed by the class passed.
    wants_str(dag_ctx.params.region)  # pyright: ignore[reportAny]
    wants_str(dag_ctx.params(TypedParams).region)
    wants_int(dag_ctx.params(TypedParams).region)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]


@task
def connect(url: str, password: str, settings: dict[str, str]) -> None: ...


with Dag("with_secrets"):
    # A placeholder is typed as the value the task receives (decision 176).
    connect(
        text(t"postgresql://etl:{secrets['etl/db']['password']}@db/etl"),
        secrets.value("etl/db#password"),
        secrets["etl/db"],
    )
    connect(
        secrets.vault["cfg"].get("url", ""),
        secrets.value("etl/db#password", default=""),
        secrets.storage("vault-2")["cfg"],
    )
    CommandOperator(
        "dump",
        ["pg_dump"],
        env={"PGPASSWORD": secrets["etl/db"]["password"]},
        secrets=["etl/api#token", secrets["etl/api"]["token"], secrets["etl/cfg"]],
    )
    # The kinds don't mix: a whole secret isn't one value, a value isn't a whole secret.
    connect(
        secrets["etl/db"],  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
        secrets["etl/db"]["password"],
        secrets.value("etl/db#password"),  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    )
    # A t-string passed whole is a `Template`: `text(...)` marks it.
    connect(
        t"{secrets['etl/db']['password']}",  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
        "x",
        {},
    )


@task(secrets=["etl/api#token"])
def reads_inside() -> int:
    token: str = task_ctx.secret("etl/api", "token")
    whole: dict[str, str] = task_ctx.secret("etl/api")
    value: str = task_ctx.secret_value("etl/api#token")
    wrong: dict[str, str] = task_ctx.secret("etl/api", "token")  # type: ignore[assignment]  # pyright: ignore[reportAssignmentType]
    return len(token) + len(whole) + len(value) + len(wrong)


@connection(base_url="https://api.example.com", token=secrets["etl/api"]["token"])
def orders_api(base_url: str, token: str) -> Iterator[dict[str, str]]:
    yield {"base_url": base_url, "token": token}


# A connection yielding a client of its own declares as any other, by itself or by name.
@task(connections=[orders_api, "warehouse"])
def opens() -> str:
    with orders_api() as api:
        url: str = api["base_url"]
        wrong: int = api["base_url"]  # type: ignore[assignment]  # pyright: ignore[reportAssignmentType]
        return url + str(wrong)


CommandOperator("export", ["true"], connections=[orders_api])


# A check takes what its connection yields, or something wider.
@orders_api.check
def reachable(api: dict[str, str]) -> None:
    assert api["base_url"]


@orders_api.check
def anything(api: object) -> None:
    assert api


@orders_api.check  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
def numbers(api: int) -> None:
    assert api > 0


billing = HTTP("billing", base_url="https://billing.example.com", token=secrets["billing"]["token"])
warehouse_db = SQL(
    "warehouse_db", url=text(t"postgresql://etl:{secrets['etl/db']['password']}@db/etl")
)
HTTP("no_name")  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]


# A typed connection gives its client's own type.
@task(connections=[billing, warehouse_db])
def typed_clients() -> int:
    with billing() as client:
        status: int = client.get("/invoices").status_code
        wrong: str = client.get("/invoices").status_code  # type: ignore[assignment]  # pyright: ignore[reportAssignmentType]
    with warehouse_db() as db:
        db.cursor().execute("SELECT 1")
    return status + len(wrong)


# A command gets connections as variables by prefix: functions, typed ones, or names.
CommandOperator(
    "dump",
    ["sh", "-c", 'psql "$DB_URL"'],
    connections={"DB": warehouse_db, "API": billing, "ORDERS": orders_api, "W": "warehouse"},
)
CommandOperator("bad", ["true"], connections={"DB": 3})  # type: ignore[dict-item]  # pyright: ignore[reportArgumentType]


# Async tasks read as what they return (M4.10), so they pass on to other tasks as sync ones do.
@task
async def async_rows() -> int:
    return 1


@task
async def async_done() -> None: ...


@task
async def async_takes(n: int) -> str:
    return await task_ctx.asecret("etl/api", "token") + str(n)


@connection(host="h")
async def async_db(host: str) -> AsyncIterator[str]:
    yield host


async def async_use() -> str:
    async with async_db() as client:
        return client.upper()


with Dag("async_types"):
    async_takes(async_rows())
    async_takes("no")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    async_done() >> async_takes(async_rows())


async def typed_connections_in_async_code() -> None:
    api = HTTP("async_api", base_url="https://example.com")
    base = SQL("async_base", url="postgresql://h/d")
    box = SSH("async_box", host="h", user="u", insecure_skip_host_check=True)
    async with api() as client:
        answer = await client.get("/")
        answer.raise_for_status()
        # What `async with` gives is the async client: an unawaited call is no answer.
        client.get("/").raise_for_status()  # type: ignore[attr-defined]  # pyright: ignore[reportAttributeAccessIssue,reportUnknownMemberType]
    with api() as sync_client:
        sync_client.get("/").raise_for_status()
    async with base() as db:
        await db.execute("SELECT 1")
    # No async side.
    async with box():  # type: ignore[attr-defined]  # pyright: ignore[reportGeneralTypeIssues]
        pass
    # An `async def` connection is only for `async with`.
    with async_db():  # type: ignore[attr-defined]  # pyright: ignore[reportGeneralTypeIssues]
        pass


async def async_tasks_in_a_test() -> None:
    # `.fn` is the coroutine of what the task returns (decision 319).
    rows: int = await async_rows.fn()
    wrong: str = await async_rows.fn()  # type: ignore[assignment]  # pyright: ignore[reportAssignmentType]
    await async_takes.fn("no")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    await async_takes.fn(rows)
    del wrong


@task
async def async_nothing() -> None:
    pass


@task(retries=1)
async def async_nothing_with_options() -> None:
    pass


@branch
async def async_choice() -> list[Task]:
    return []


async def async_values_in_a_test() -> None:
    # `-> None` is `Done` in a DAG, and `None` from `.fn`, as it is at run time.
    nothing: Coroutine[object, object, None] = async_nothing.fn()
    await nothing
    await async_nothing_with_options.fn()
    await async_nothing.override(retries=2).fn()
    done: Done = await async_nothing.fn()  # type: ignore[func-returns-value,assignment]  # pyright: ignore[reportAssignmentType]
    chosen: list[Task] | Task = await async_choice.fn()
    del done, chosen


@sensor(max_wait=timedelta(hours=1))
async def waits_for(name: str) -> int:
    return len(name)


@sensor.poke(every=timedelta(minutes=1))
async def poked(name: str) -> str | NotYet:
    return name or NOT_YET


# A poke may be a plain `def` (decision 489); `@sensor` itself stays `async def`.
@sensor.poke(every=timedelta(minutes=1))
def plain_poke(name: str) -> str | NotYet:
    return name or NOT_YET


# Refused: mypy finds no form taking it, pyright no type for what it makes.
@sensor  # type: ignore[arg-type]  # pyright: ignore[reportCallIssue,reportArgumentType,reportUntypedFunctionDecorator]
def plain_sensor() -> int:
    return 1


@task
def takes_text(text: str) -> None:
    del text


@task
def takes_number(number: int) -> None:
    del number


@task
def takes_either(number: int | TimedOut) -> None:
    del number


with Dag("sensors_typed"):
    # A wait step's call is its value or `TimedOut`: a task taking the value says which it wants.
    waited = waits_for("a")
    takes_number(waited.on(int))
    takes_number(waited)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    takes_text(waited.on(int))  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    takes_either(waited.on(int, TimedOut))
    waited >> takes_text("after")
    waited.on(TimedOut) >> takes_text("late")
    chain(waited.on(int, TimedOut), takes_text("always"))
    takes_text(poked("a").on(str))
    takes_text(plain_poke("a").on(str))
    takes_number(plain_poke("a").on(str))  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]

    # `first_of` is the tasks' value; with its winner, a pair; `at_least` a list.
    earliest = first_of(waited.on(int), poked("b").on(str))
    takes_either(earliest)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
    takes_number(first_of(waited.on(int), waits_for("c").on(int)))
    value, winner = first_of(waited.on(int), waits_for("d").on(int), with_winner=True)
    takes_number(value)
    takes_text(winner)
    many: list[int] = at_least(2, waited.on(int), waits_for("e").on(int), waits_for("f").on(int))
    quorum, quorum_by = at_least(1, waited.on(int), waits_for("g").on(int), with_winner=True)
    takes_number(quorum[0])  # a reference's index, read when the task runs
    takes_text(quorum_by[0])
    del many


async def sensors_in_a_test() -> None:
    number: int = await waits_for.fn("a")
    maybe: str | NotYet = await poked.fn("a")
    plainly: str | NotYet = await plain_poke.fn("a")
    text: str = await poked.fn("a")  # type: ignore[assignment]  # pyright: ignore[reportAssignmentType]
    del number, maybe, text, plainly


@task
def sync_rows() -> int:
    return 1


sync_rows.fn()  # type: ignore[attr-defined]  # pyright: ignore[reportAttributeAccessIssue,reportUnknownMemberType]


# Events posted through the API (decision 354): the node's value is the `ReceivedEvent[Json]`, a
# waiting sensor's and trigger's function takes the event first.
@task
def shipped(order: str, packed: ReceivedEvent[Json]) -> str:
    return order + packed.key


@trigger(wait_for=EventNamed("paid"))
async def on_paid(event: ReceivedEvent[Json], least: int) -> Event[int] | None:
    return None


with Dag("events_typed", trigger=on_paid(least=5)):
    packed = wait_for(EventNamed("packed", key=dag_ctx.event.key))
    shipped(dag_ctx.event.key, packed.on(ReceivedEvent[Json]))

    @sensor(wait_for=EventNamed("labelled", key=dag_ctx.event.key))
    async def labelled(event: ReceivedEvent[Json], copies: int) -> int | NotYet:
        return copies

    printed: int = labelled(copies=2).on(int)
    shipped(dag_ctx.event.key, packed)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]


# Decision notes 74 and 77: what a selector hands over is a `ReceivedEvent`, a class of its own; a
# function may say so to read its origin; `EventSelector` and `RunSelector` are the same classes.
@task
def from_peer(paid: ReceivedEvent[Json]) -> str | None:
    return paid.sender if paid.verified and not paid.own else paid.federation


@trigger(wait_for=EventSelector(prefix="orders.", messages=[Messages.OWN, "globex/*"]))
async def on_orders(event: ReceivedEvent[Json]) -> Event[Json] | None:
    return Event(data=event.name) if event.verified else None


# Decision note 77: two classes; `.event` is the plain one, a `ReceivedEvent` isn't an `Event`.
@trigger(wait_for=EventNamed("paid"))
async def passed_on(event: ReceivedEvent[Json]) -> Event[Json] | None:
    plain: Event[Json] = event.event
    return plain if event.local else event  # type: ignore[return-value]  # pyright: ignore[reportReturnType]


with Dag("origins_typed", trigger=on_orders()):
    received: ReceivedEvent[Json] = wait_for(EventNamed("paid", messages=Messages.ANYONE)).on(
        ReceivedEvent[Json]
    )
    from_peer(received)

    @sensor(wait_for=EventNamed("labelled"))
    async def checked(event: ReceivedEvent[Json]) -> bool | NotYet:
        return event.local

    checked().on(bool)
    origin: str | None = dag_ctx.event.sender
    selected: type[RunOf] = RunSelector
    del origin, selected


# `@trigger.poke(batch=...)` (decision 352): a run reads the items gathered, `list[Event[T]]`.
@trigger.poke(every=timedelta(minutes=1), batch=timedelta(minutes=10))
async def found_files(after: str | None) -> list[Event[str]]:
    return []


# Its events' data is the items' list (`dag_ctx.event.data` itself is typed `Any` for now).
batched: TriggerFunction[..., list[Event[str]]] = found_files


# A trigger's poke may be a plain `def` too (decision 489), batched or not.
@trigger.poke(every=timedelta(minutes=1))
def plain_trigger_poke(after: str | None) -> list[Event[int]]:
    return []


@trigger.poke(every=timedelta(minutes=1), batch=timedelta(minutes=10))
def plain_found_files(after: str | None) -> list[Event[str]]:
    return []


@trigger  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]
def plain_trigger(after: str | None) -> list[Event[int]]:
    return []


plainly_poked: TriggerFunction[..., int] = plain_trigger_poke
plainly_batched: TriggerFunction[..., list[Event[str]]] = plain_found_files
