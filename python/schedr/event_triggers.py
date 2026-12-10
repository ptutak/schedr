"""Event triggers: ``@trigger`` and ``@trigger.poke``, whose events start a DAG's runs.

A trigger belongs to its DAG, not to a run: ``Dag("ingest", trigger=new_files(prefix="s3://in/"))``.
It runs in a worker's watcher host for as long as the DAG is live and hands schedr events. Each new
key starts a run, a key seen before starts none, and the last key acted on comes back as ``after``
whenever the trigger starts again.
"""

import dataclasses
import inspect
import typing
import unicodedata
from collections.abc import AsyncIterator, Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    Concatenate,
    Self,
    Unpack,
    get_args,
    get_origin,
    overload,
)

from schedr import _secrets
from schedr._build import log_found, service_uses, services_of, to_value
from schedr._model import TypeDesc
from schedr._model.tasks import SensorKind, SensorMode, SensorWaitFor, Task, TaskSettings
from schedr._model.trigger import EventTrigger as EventTriggerModel
from schedr._secrets import SecretsArg
from schedr._serialization import describe
from schedr.connections import ConnectionsArg, declared_connections
from schedr.run_of import RunOf, RunResult, call_limit_ms, run_parameter
from schedr.triggers import UNSET, Moment, Trigger, _Unset, _window
from schedr_codec.annotations import type_hints
from schedr_extension._typed import ServiceProxy

if TYPE_CHECKING:
    from schedr.named_events import EventNamed

MAX_KEY_BYTES = 1024
"""The longest key an event may have: it is stored with every event."""

_SHOWN_ODDLY = frozenset(
    "\u2028\u2029\u200e\u200f\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069"
)
"""Line separators and bidirectional marks: a terminal or a page acts on them (as the master)."""


def key_problem(key: str) -> str | None:
    """Why ``key`` can't be an event's or a Parcel's key, if it can't (the master's rules).

    Returns:
        What a key must be, naming what was given; ``None`` for a good one.
    """
    if not key or len(key.encode()) > MAX_KEY_BYTES or acts_on_display(key):
        return (
            f"a key has 1 to {MAX_KEY_BYTES} bytes and no control, line-separator or "
            f"bidirectional characters, got {key[:40]!r}"
        )
    return None


def acts_on_display(key: str) -> bool:
    """Whether a key holds what a terminal or a page would act on instead of showing it.

    Returns:
        True for a control character, a line or paragraph separator, or a bidirectional mark.
    """
    return any(unicodedata.category(c) == "Cc" or c in _SHOWN_ODDLY for c in key)


AFTER = "after"
"""The parameter every trigger function takes first: the last key acted on, or ``None``."""


@dataclass(frozen=True, slots=True)
class Event[T = None]:
    """What a trigger found: a new ``key`` starts a run, with its ``data``.

    Attributes:
        key: Identifies it in its DAG: a key seen before starts no run. Required, but for an
            ``@trigger(wait_for=...)``'s, where it is that run's ID unless given.
        data: What the run gets as ``dag_ctx.event.data``.
        at: When it happened, if you know: the run is planned for this moment (else for when
            schedr received it). Give it time-zone aware.
    """

    key: str = ""
    # `T` is `None` unless it is given.
    data: T = None  # type: ignore[assignment]  # pyright: ignore[reportAssignmentType]
    at: datetime | None = None

    def __post_init__(self) -> None:
        """Checks what can't be stored.

        Raises:
            TypeError: For a key that isn't a non-empty string, or a naive ``at``.
        """
        if not isinstance(self.key, str):
            raise TypeError(f"an event's key must be a non-empty string, got {self.key!r}")
        control = acts_on_display(self.key)
        if len(self.key.encode()) > MAX_KEY_BYTES or control:
            raise TypeError(
                f"an event's key has at most {MAX_KEY_BYTES} bytes and no control, line-separator "
                "or bidirectional characters, got "
                f"{self.key[:40]!r}..."
            )
        if self.at is not None and self.at.tzinfo is None:
            raise TypeError(f"event `{self.key}`: `at` must be time-zone aware, got {self.at}")


@dataclass(frozen=True, slots=True)
class ReceivedEvent[T = None]:
    r"""An event schedr hands over to an ``EventNamed``: posted here or delivered as a message.

    What a ``wait_for(EventNamed(...))`` step gives, and an ``@sensor``'s or ``@trigger``'s
    function waiting for one gets: its key, data and time, as an :class:`Event`'s, and its
    origin, read-only metadata as a socket gives its peer's address (decision notes 57 and 65).
    A class of its own, not an ``Event`` (decision note 77): a value is one or the other, never
    both, so nothing can drop or make up an origin; ``.event`` is the plain ``Event``.

    Attributes:
        key: Its key.
        data: Its data.
        at: When it happened (when schedr received it, unless the poster said).
        name: Its name: what an ``EventNamed(prefix=...)`` matched.
        federation: A verified message's federation; ``None`` for one posted here or
            unverified.
        sender: A verified message's sender; ``None`` for one posted here or unverified.
        local: Posted in this deployment, not a message.
        own: From this deployment's side: posted here, or a message of its postman's own
            federation (decision note 75).
    """

    # No defaults: schedr writes every field (decision note 77).
    key: str
    data: T
    at: datetime | None
    name: str | None
    federation: str | None
    sender: str | None
    local: bool
    own: bool

    def __post_init__(self) -> None:
        """Checks its origin is one schedr stamps (decision note 75).

        Raises:
            ValueError: For an origin no delivery gives: local but not own or with a sender,
                or a federation without a sender or the other way round.
        """
        if self.local and (not self.own or self.federation or self.sender):
            raise ValueError(
                f"event `{self.key}`: posted here (local) is own, with no federation or sender"
            )
        if (self.federation is None) != (self.sender is None):
            raise ValueError(
                f"event `{self.key}`: a verified message has a federation and a sender, an "
                "unverified one neither"
            )

    @property
    def verified(self) -> bool:
        """Local, or a message from a sender a postman verified (decision note 75)."""
        return self.local or self.sender is not None

    @property
    def event(self) -> Event[T]:
        """The plain :class:`Event`: its key, data and time, without the origin.

        What a trigger function returns to start a run with it.
        """
        return Event(self.key, self.data, self.at)


def made_event(value: object, where: str) -> Event[object]:
    """``value``, an event a trigger gave to start a run, checked to be an :class:`Event`.

    Every event user code hands schedr goes through here (agy's seventh review of M5.4c): a
    ``ReceivedEvent`` is refused, not read as the plain one, so its origin is neither carried
    into a run as the trigger's own nor dropped unseen (decision note 77).

    Args:
        value: What the trigger gave.
        where: The trigger, for the message.

    Returns:
        The event.

    Raises:
        TypeError: For anything but an ``Event``, pointing a ``ReceivedEvent`` to ``.event``.
    """
    if isinstance(value, Event):
        return value
    hint = (
        " (`.event` is a received event's plain `Event`, without its origin)"
        if isinstance(value, ReceivedEvent)
        else ""
    )
    raise TypeError(f"{where} gives `Event`s, got {type(value).__name__}{hint}")


MAX_IN_FLIGHT = 100
"""The most ``in_flight`` takes (the master's validation says the same)."""


class TriggerOptions(typing.TypedDict, total=False):
    """What ``@trigger`` and ``@trigger.poke`` take besides the function."""

    secrets: SecretsArg
    connections: ConnectionsArg
    in_flight: int
    """How many of its events may be on their way to the master, not yet stored: 16 by
    default, 1 to 100. A source that consumes what it reads (a queue it pops) loses up to this
    many if its worker is lost; 1 keeps that to one."""
    uses: Sequence[object]
    """The services it calls that its code doesn't show (decision 537): their proxies."""


def _service_uses_given(uses: Sequence[object] | None, where: str) -> list[ServiceProxy]:
    """A trigger's ``uses=``: the services it calls that its code doesn't show (decision 537).

    Raises:
        TypeError: For what isn't a service's proxy: a trigger has no resources.
    """
    given = list(uses or ())
    proxies = [used for used in given if isinstance(used, ServiceProxy)]
    if len(proxies) < len(given):
        other = next(used for used in given if not isinstance(used, ServiceProxy))
        msg = (
            f"{where}: `uses=` takes the services it calls (their proxies), got {other!r}: a "
            "trigger has no resources"
        )
        raise TypeError(msg)
    return proxies


def event_data_hint(annotation: object, where: str) -> object:
    """The type of a trigger's events' data, from its function's return annotation.

    Args:
        annotation: ``AsyncIterator[Event[T]]`` or ``list[Event[T]]``.
        where: Who it is, for messages.

    Returns:
        ``T``; ``None`` for a plain ``Event``.

    Raises:
        TypeError: For an annotation saying something else.
    """
    args = get_args(annotation)
    event = args[0] if len(args) == 1 else None
    if event is Event:
        return None
    if get_origin(event) is Event:
        return get_args(event)[0]
    raise TypeError(
        f"{where}: annotate it with what it gives, `AsyncIterator[Event[T]]` for `@trigger` and "
        f"`list[Event[T]]` for `@trigger.poke`, got `{annotation}`"
    )


@dataclass(frozen=True, slots=True)
class EventTrigger(Trigger):
    """A trigger function called with its arguments: what ``Dag(trigger=...)`` takes.

    Attributes:
        function: The trigger function.
        arguments: Its literal arguments.
        queue: The queue of the workers that may run it.
        restart_if_idle: Started again from its bookmark when no event came for this long.
        start: It runs from this moment on.
        end: It stops at this moment.
    """

    function: TriggerFunction[..., Any]
    arguments: Mapping[str, object] = field(default_factory=dict)
    queue: str | None = None
    restart_if_idle: timedelta | None = None
    start: Moment = None
    end: Moment = None

    def __post_init__(self) -> None:
        """Checks the options.

        Raises:
            ValueError: For a restart time that isn't more than zero, or ``start`` after ``end``.
        """
        if self.restart_if_idle is not None and self.restart_if_idle <= timedelta(0):
            raise ValueError(f"restart_if_idle must be more than zero, got {self.restart_if_idle}")
        _window(self.start, self.end, "UTC")

    def override(
        self,
        *,
        queue: str | _Unset | None = UNSET,
        restart_if_idle: timedelta | _Unset | None = UNSET,
        start: Moment | _Unset = UNSET,
        end: Moment | _Unset = UNSET,
    ) -> Self:
        """The same trigger with some options changed.

        Args:
            queue: The queue of the workers that may run it.
            restart_if_idle: Started again from its bookmark when no event came for this long.
            start: It runs from this moment on.
            end: It stops at this moment.

        Returns:
            A new trigger.

        Raises:
            ValueError: For a value the class rejects.
        """
        return self._changed(
            {"queue": queue, "restart_if_idle": restart_if_idle, "start": start, "end": end}
        )

    def _changed(self, changes: dict[str, object]) -> Self:
        given = {name: value for name, value in changes.items() if value is not UNSET}
        return dataclasses.replace(self, **given)  # type: ignore[arg-type]

    def to_model(self) -> EventTriggerModel:
        """The trigger in DAG JSON.

        Returns:
            Its function as a task of kind ``sensor``, and its options.
        """
        first, last = _window(self.start, self.end, "UTC")
        idle = self.restart_if_idle
        return EventTriggerModel(
            task=self.function.task_model(self.arguments, self.queue),
            restart_if_idle_ms=None if idle is None else round(idle / timedelta(milliseconds=1)),
            start=first,
            end=last,
            run_retries=self.function.run_retries,
        )


def event_for_run[T](
    event: Event[T],
    run: RunResult[Any] | ReceivedEvent[Any],
    lag: timedelta | None,
) -> Event[T]:
    """What an ``@trigger(wait_for=...)``'s event is, as its function returned it for ``run``.

    Its key is the run's ID unless it gives one; its moment the run's ``planned_for`` plus the
    ``RunOf``'s ``lag``, unless it gives one (decision 353). Called for an event posted
    (``EventNamed``, decision 354): that event's key and moment unless it gives them.

    Returns:
        The event, filled in.
    """
    if isinstance(run, ReceivedEvent):
        return dataclasses.replace(event, key=event.key or run.key, at=event.at or run.at)
    at = event.at
    if at is None and lag is not None:
        at = run.planned_for + lag
    return dataclasses.replace(event, key=event.key or run.run_id, at=at)


DEFAULT_CALL_TIMEOUT = timedelta(minutes=10)
"""How long an ``@trigger(wait_for=...)``'s call may take unless it says (decision 353)."""


class TriggerFunction[**P, R]:
    """A function decorated with ``@trigger`` or ``@trigger.poke``.

    Called with its arguments, without ``after``, it is what ``Dag(trigger=...)`` takes.
    """

    def __init__(
        self,
        fn: Callable[..., object],
        every: timedelta | None,
        options: TriggerOptions,
        wait_for: RunOf | EventNamed | None = None,
        run_retries: int | None = None,
        timeout: timedelta | None = None,
        batch: timedelta | None = None,
    ) -> None:
        """Wraps ``fn`` as a trigger.

        Args:
            fn: The function.
            every: How often to call it (``@trigger.poke``); ``None``: it yields events.
            options: What it declares.
            wait_for: ``@trigger(wait_for=RunOf(...))``: called once per run of that DAG that
                ends, with it as its first parameter (decision 353); ``EventNamed(...)``: once
                per event of that name posted, with it (decision 354).
            run_retries: With ``wait_for``, how many times a run it raised on is tried again
                before it is passed; ``None``: tried until ``schedr triggers skip`` passes it.
            timeout: With ``wait_for``, how long one call may take, 10 minutes by default; a call
                over it is cancelled, failing as a raise does.
            batch: ``@trigger.poke(batch=...)``: what the pokes return is gathered this long from
                the first item, then sent as one event (decision 352).

        Raises:
            TypeError: If ``fn`` can't be a trigger.
        """
        self.fn = fn
        self.task_id: str = getattr(fn, "__name__", "trigger")
        self._every = every
        self.in_flight = options.get("in_flight")
        self._uses = _service_uses_given(options.get("uses"), f"@trigger `{self.task_id}`")
        self.batch = batch
        self.wait_for = wait_for
        self.run_retries = run_retries
        # With `wait_for=`: the parameter the run is given as, and how long a call may take.
        self.run_param = ""
        self.timeout_ms: int | None = None
        where = f"@trigger `{self.task_id}`"
        if wait_for is None and timeout is not None:
            raise TypeError(f"{where}: `timeout` is for a trigger with `wait_for=`")
        if wait_for is not None:
            self.timeout_ms = call_limit_ms(
                DEFAULT_CALL_TIMEOUT if timeout is None else timeout, where
            )
            if self.in_flight is not None:
                raise TypeError(
                    f"{where}: `in_flight` is for a trigger without `wait_for=`, which tells one "
                    "event a call"
                )
            self._init_waiting(fn, where, options)
            return
        if run_retries is not None:
            raise TypeError(f"{where}: `run_retries` is for a trigger with `wait_for=`")
        in_flight = self.in_flight
        if in_flight is not None and (
            isinstance(in_flight, bool)
            or not isinstance(in_flight, int)
            or not 1 <= in_flight <= MAX_IN_FLIGHT
        ):
            raise TypeError(
                f"{where}: `in_flight` is a whole number from 1 to {MAX_IN_FLIGHT}, "
                f"got {in_flight!r}"
            )
        if every is None and not inspect.isasyncgenfunction(fn):
            raise TypeError(
                f"{where} must be an async generator (`async def` with `yield`): it shares its "
                "event loop with others, and yields events for as long as its DAG is live"
            )
        # A poke may be a plain `def`, called on the host's threads (decision 489).
        if every is not None and (
            inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn)
        ):
            raise TypeError(
                f"@trigger.poke `{self.task_id}` yields: a poke returns the events it found, "
                "`-> list[Event[T]]`"
            )
        if every is not None and every <= timedelta(0):
            raise TypeError(f"{where}: `every` must be more than zero, got {every}")
        if batch is not None and (
            not isinstance(batch, timedelta)
            or batch <= timedelta(0)
            or batch % timedelta(milliseconds=1)
        ):
            raise TypeError(
                f"{where}: `batch` is a timedelta above zero, in whole milliseconds, got {batch!r}"
            )
        self._signature = inspect.signature(fn)
        if next(iter(self._signature.parameters), None) != AFTER:
            raise TypeError(
                f"{where}: its first parameter is `{AFTER}: str | None`, the last key acted on"
            )
        self._secrets = _secrets.declared(options.get("secrets") or (), where)
        self._connections = declared_connections(options.get("connections"), where) or ()
        self._data_hint = event_data_hint(type_hints(fn, where).get("return"), where)

    def _init_waiting(self, fn: Callable[..., object], where: str, options: TriggerOptions) -> None:
        """As ``__init__``, for ``wait_for=``: the run first, ``-> Event[T] | None``."""
        if not inspect.iscoroutinefunction(fn):
            raise TypeError(
                f"{where}: with `wait_for=`, it is `async def`, called once per run and returning "
                "an `Event` or `None`"
            )
        if self.run_retries is not None and self.run_retries < 0:
            raise TypeError(f"{where}: `run_retries` is at least 0, got {self.run_retries}")
        from schedr.named_events import EventNamed  # noqa: PLC0415 (it imports this module)

        wait_for = self.wait_for
        lag = wait_for.lag if isinstance(wait_for, RunOf) else None
        if isinstance(wait_for, EventNamed) and wait_for.key is not None:
            raise TypeError(
                f"{where}: an EventNamed it waits for takes no `key`: it is called for every "
                "event of its name"
            )
        if lag is not None and lag < timedelta(0):
            raise TypeError(
                f"{where}: its RunOf's `lag` can't be negative: a run can't be planned before "
                "the one starting it"
            )
        given = ReceivedEvent if isinstance(wait_for, EventNamed) else RunResult
        self.run_param = run_parameter(fn, where, given)
        signature = inspect.signature(fn)
        self._signature = signature.replace(parameters=list(signature.parameters.values())[1:])
        self._secrets = _secrets.declared(options.get("secrets") or (), where)
        self._connections = declared_connections(options.get("connections"), where) or ()
        returned = type_hints(fn, where).get("return")
        kept = [a for a in get_args(returned) if a is not type(None)]
        event = kept[0] if len(kept) == 1 and type(None) in get_args(returned) else None
        if event is not Event and get_origin(event) is not Event:
            raise TypeError(
                f"{where}: with `wait_for=`, annotate it `-> Event[T] | None`, got `{returned}`"
            )
        self._data_hint = None if event is Event else get_args(event)[0]

    def __call__(self, *args: object, **kwargs: object) -> EventTrigger:
        """The trigger with its arguments, for ``Dag(trigger=...)``.

        Returns:
            What ``Dag(trigger=...)`` takes.

        Raises:
            TypeError: For arguments its function doesn't take.
        """
        where = f"@trigger `{self.task_id}`"
        if self.wait_for is not None:
            try:
                bound = self._signature.bind(*args, **kwargs)
            except TypeError as e:
                raise TypeError(f"{where}: {e}") from e
            return EventTrigger(self, dict(bound.arguments))
        if AFTER in kwargs:
            raise TypeError(f"{where}: schedr fills in `{AFTER}`")
        try:
            bound = self._signature.bind(None, *args, **kwargs)
        except TypeError as e:
            raise TypeError(f"{where}: {e}") from e
        arguments = {name: value for name, value in bound.arguments.items() if name != AFTER}
        return EventTrigger(self, arguments)

    @property
    def every(self) -> timedelta | None:
        """How often schedr calls it, for ``@trigger.poke``."""
        return self._every

    @property
    def every_ms(self) -> int:
        """``every`` in milliseconds; 0 for a generator."""
        return 0 if self._every is None else round(self._every / timedelta(milliseconds=1))

    def data_type(self) -> TypeDesc:
        """The type of its events' data: with ``batch``, the list of the items gathered.

        Returns:
            What ``dag_ctx.event.data`` is.
        """
        if self.batch is not None:
            return describe(list[Event[self._data_hint]])  # type: ignore[name-defined]
        return describe(self._data_hint)

    @property
    def batch_ms(self) -> int | None:
        """``batch`` in milliseconds, if it has one."""
        return None if self.batch is None else self.batch // timedelta(milliseconds=1)

    def task_model(self, arguments: Mapping[str, object], queue: str | None) -> Task:
        """Its function as a task of kind ``sensor``, which isn't in the graph.

        Args:
            arguments: Its literal arguments.
            queue: Its queue; ``None``: the default one.

        Returns:
            The task.

        Raises:
            TypeError: For an argument that isn't a literal.
        """
        values = {}
        for name, value in arguments.items():
            upstream: list[Any] = []
            values[name] = to_value(value, name, upstream)
            if upstream or values[name].references():
                raise TypeError(
                    f"@trigger `{self.task_id}`: `{name}` must be a literal, as no run exists yet"
                )
        every = self._every
        wait_for = self.wait_for
        kind = SensorKind(
            values,
            SensorMode.LOOP if every is None else SensorMode.POKE,
            None if every is None else round(every / timedelta(milliseconds=1)),
            wait_for=None
            if wait_for is None
            else SensorWaitFor(
                wait_for.dag, wait_for.task, wait_for.lag_ms, self.run_param, self.timeout_ms
            )
            if isinstance(wait_for, RunOf)
            else SensorWaitFor(
                None, None, None, self.run_param, self.timeout_ms, event=wait_for.spec
            ),
            batch_ms=self.batch_ms,
            in_flight=self.in_flight,
        )
        settings = TaskSettings(timeout_ms=None)
        if queue is not None:
            settings = dataclasses.replace(settings, queue=queue)
        # The services its function calls (decision 536), as a task's.
        found = services_of(self.fn)
        log_found(f"trigger `{self.task_id}`", found)
        if used := [*found, *self._uses]:
            services = service_uses(used, f"trigger `{self.task_id}`")
            settings = dataclasses.replace(settings, services=services)
        return Task(
            self.task_id,
            kind,
            self.data_type(),
            settings,
            secrets=self._secrets,
            connections=self._connections,
        )


class _TriggerDecorator(typing.Protocol):
    """What ``@trigger(...)`` gives."""

    def __call__[T, **P](
        self, fn: Callable[P, AsyncIterator[Event[T]]], /
    ) -> TriggerFunction[..., T]: ...


class _WaitForDecorator(typing.Protocol):
    """What ``@trigger(wait_for=...)`` gives: the run is its first parameter, never the DAG's."""

    def __call__[T, D, **P](
        self,
        fn: Callable[Concatenate[RunResult[T], P], Coroutine[object, object, Event[D] | None]],
        /,
    ) -> TriggerFunction[P, D]: ...


class _WaitForEventDecorator(typing.Protocol):
    """What ``@trigger(wait_for=EventNamed(...))`` gives: the event is its first parameter."""

    def __call__[T, D, **P](
        self,
        fn: Callable[Concatenate[ReceivedEvent[T], P], Coroutine[object, object, Event[D] | None]],
        /,
    ) -> TriggerFunction[P, D]: ...


class _BatchDecorator(typing.Protocol):
    """What ``@trigger.poke(batch=...)`` gives: a run reads the items as ``list[Event[T]]``.

    Its function is an ``async def``, or a plain ``def`` (decision 489).
    """

    @overload
    def __call__[T, **P](
        self, fn: Callable[P, Coroutine[object, object, Sequence[Event[T]]]], /
    ) -> TriggerFunction[..., list[Event[T]]]: ...
    @overload
    def __call__[T, **P](
        self, fn: Callable[P, Sequence[Event[T]]], /
    ) -> TriggerFunction[..., list[Event[T]]]: ...


class _PokeDecorator(typing.Protocol):
    """What ``@trigger.poke(...)`` gives: an ``async def``, or a plain ``def`` (decision 489)."""

    @overload
    def __call__[T, **P](
        self, fn: Callable[P, Coroutine[object, object, Sequence[Event[T]]]], /
    ) -> TriggerFunction[..., T]: ...
    @overload
    def __call__[T, **P](
        self, fn: Callable[P, Sequence[Event[T]]], /
    ) -> TriggerFunction[..., T]: ...


class _Trigger:
    """``@trigger`` and ``@trigger.poke``."""

    @overload
    def __call__[T, **P](
        self, fn: Callable[P, AsyncIterator[Event[T]]], /
    ) -> TriggerFunction[..., T]: ...
    @overload
    def __call__(
        self,
        /,
        *,
        wait_for: RunOf,
        run_retries: int | None = None,
        timeout: timedelta | None = None,
        **options: Unpack[TriggerOptions],
    ) -> _WaitForDecorator: ...
    @overload
    def __call__(
        self,
        /,
        *,
        wait_for: EventNamed,
        run_retries: int | None = None,
        timeout: timedelta | None = None,
        **options: Unpack[TriggerOptions],
    ) -> _WaitForEventDecorator: ...
    @overload
    def __call__(self, /, **options: Unpack[TriggerOptions]) -> _TriggerDecorator: ...
    def __call__(
        self,
        fn: Callable[..., object] | None = None,
        /,
        *,
        wait_for: RunOf | EventNamed | None = None,
        run_retries: int | None = None,
        timeout: timedelta | None = None,
        **options: Unpack[TriggerOptions],
    ) -> object:
        """Makes an async generator a trigger: ``-> AsyncIterator[Event[T]]``, yielding events.

        It takes ``after: str | None`` first, the last key acted on: go on from there. It never
        ends; if it returns, or raises, it is an error on its status. Read secrets and open
        connections as a task does, declaring them here.

        With ``wait_for=RunOf(...)`` it is an ``async def`` instead, called once for each run of
        that DAG (or its task) that ends while this DAG is live, whatever its state, with it as
        its first parameter, ``run: RunResult[T]``: ``-> Event[D] | None``, ``None`` starting no
        run. The event's key is that run's ID unless it gives one. One that raises is tried
        again on the same run; ``run_retries`` passes it after so many tries, and ``schedr
        triggers skip <dag>`` passes it by hand (decision 353).

        With ``wait_for=EventNamed(...)`` it is called the same way once for each event of that
        name posted while this DAG is live, ``event: ReceivedEvent[T]``; the event it returns has
        that event's key and moment unless it gives them (decision 354).

        Args:
            fn: The function (``@trigger`` without arguments).
            wait_for: The runs, or the events, it is called for.
            run_retries: With ``wait_for``, how many times a run it raised on is tried again
                before it is passed; ``None``: until ``schedr triggers skip``.
            timeout: With ``wait_for``, how long one call may take, 10 minutes by default; one
                over it is cancelled and fails as a raise does. A call blocking the event loop
                (``time.sleep``) is ended by the host's 30-second rule instead.
            **options: ``secrets`` and ``connections``, as for ``@task``; ``in_flight``, how
                many events may be on their way to the master (16 by default, 1 to 100).

        Returns:
            The trigger, or a decorator making one.
        """
        from schedr.named_events import EventNamed  # noqa: PLC0415 (it imports this module)
        from schedr.parcels import ParcelReader  # noqa: PLC0415 (a cycle)

        given: object = wait_for
        if isinstance(given, ParcelReader):
            # DN114: a call is neither a step nor a run, so nothing would settle its Parcel.
            raise TypeError(
                "@trigger: `wait_for=` doesn't read a depot: give the DAG "
                "`trigger=depot.parcels(...)`, a run per Parcel, and filter in its first step"
            )
        if given is not None and not isinstance(given, RunOf | EventNamed):
            raise TypeError(f"@trigger: `wait_for` takes a RunOf or an EventNamed, got {given!r}")

        def made(function: Callable[..., object]) -> object:
            return TriggerFunction(function, None, options, wait_for, run_retries, timeout)

        return made if fn is None else made(fn)

    @overload
    def poke(self, *, every: timedelta, **options: Unpack[TriggerOptions]) -> _PokeDecorator: ...
    @overload
    def poke(
        self, *, every: timedelta, batch: timedelta, **options: Unpack[TriggerOptions]
    ) -> _BatchDecorator: ...
    def poke(
        self,
        *,
        every: timedelta,
        batch: timedelta | None = None,
        **options: Unpack[TriggerOptions],
    ) -> object:
        """Makes a function a trigger that schedr calls every ``every``.

        It returns the events it found, oldest first: ``-> list[Event[T]]``. An empty list leaves
        no trace. Each call is limited to ``every``, and calls never overlap.

        It is an ``async def``, or a plain ``def`` (a blocking client), called on the host's
        threads with the trigger's context, log and secrets; a plain call over ``every`` is
        stopped as an ``asyncio.to_thread`` call is (decision 489).

        With ``batch=``, what the pokes return is gathered from the first item for that long,
        then sent as one event: its key the last item's (so ``after`` keeps its meaning), its
        data the items themselves, ``list[Event[T]]``, as ``dag_ctx.event.data`` reads them. A
        window with nothing starts no run; one near the trigger's `max_output_size` goes early.
        Items not sent when the trigger is started again are found again from its bookmark,
        which a poke that consumes what it reads can't (decision 352).

        Args:
            every: How often to call it.
            batch: How long to gather items before sending them as one event.
            **options: As for ``@trigger``.

        Returns:
            A decorator making the trigger.
        """

        def made(function: Callable[..., object]) -> object:
            return TriggerFunction(function, every, options, batch=batch)

        return made


trigger = _Trigger()
"""``@trigger`` and ``@trigger.poke``."""
