"""Parcels between deployments (decision 549): addressed, confirmed and resent.

Events are sent and forgotten, as UDP datagrams; Parcels are confirmed and resent, as TCP. A
deployment has one depot of a name, ``orders = Depot("orders")``, and its DAGs read it through
one reader each, ``orders.parcels("acme-us/*")``: as a trigger, a wait, a task's ``parcels=``
or a sensor's ``wait_for=``. A DAG sends with the ``Parcel(...)`` node, which the master sends
and holds until its sender is told what it waits for (``Delivered`` or ``Read``), and reads
the replies of what it sent with ``sent.replies()``.
"""

from __future__ import annotations

import enum
import sys
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Final, Protocol, Self, overload

from schedr import _build
from schedr import outcomes as _outcomes
from schedr._annotations import annotations_problem
from schedr._model import (
    DagDepot,
    DagReplies,
    Declared,
    EdgeKind,
    ParcelKind,
    ParcelsTrigger,
    ReaderRef,
    ReaderSpec,
    WaitForParcelsKind,
    validate_event_name,
)
from schedr._model.parcels import READER_MOST
from schedr._model.registry import location_for
from schedr._model.values import LiteralValue, RefValue, SecretRef, Value
from schedr._serialization.describe import describe
from schedr.event_triggers import key_problem
from schedr.outcomes import Data, TimedOut
from schedr.tasks import Output
from schedr.triggers import Trigger
from schedr.types import Json

if TYPE_CHECKING:
    from schedr.outcomes import Waited

NAME_MOST: Final = 200
"""The most characters of a federation's or a sender's name (decision note 57)."""

MAX_REASON: Final = 200
"""The most characters of a refusal's reason, as of any receipt's."""

SENDER_FORMS: Final = "`acme-us/prod-us`, `acme-us/*`, `*/prod-us` or `*/*`"
"""The forms a reader's sender takes."""


def _is_name(name: str) -> bool:
    """Whether ``name`` is a federation's or a sender's: ASCII letters, digits, ``-``, ``_``."""
    return (
        0 < len(name) <= NAME_MOST
        and name.isascii()
        and all(c.isalnum() or c in "-_" for c in name)
    )


def _check_sender(form: object, where: str) -> str:
    """A reader's sender, checked: one of the four forms.

    No ``Messages`` values: every Parcel is verified.

    Raises:
        TypeError: For what isn't one.
    """
    if isinstance(form, str) and "/" in form:
        federation, _, sender = form.partition("/")
        if (federation == "*" or _is_name(federation)) and (sender == "*" or _is_name(sender)):
            return form
    raise TypeError(f"{where}: a sender is {SENDER_FORMS}, got {form!r}")


def _check_address(address: str, where: str) -> str:
    """A deployment's address, ``federation/sender``, no wildcard.

    Raises:
        TypeError: For what isn't one.
    """
    federation, _, sender = address.partition("/")
    if not (_is_name(federation) and _is_name(sender)):
        raise TypeError(
            f"{where}: `{address}` isn't an address: `federation/sender`, e.g. "
            "`acme-eu/prod-eu` (no wildcard: a Parcel goes to one deployment)"
        )
    return address


def _check_depot(name: object, where: str) -> str:
    """A depot's name: an event name's rules.

    Raises:
        TypeError: For what isn't one.
    """
    if not isinstance(name, str):
        raise TypeError(f"{where}: a depot's name is a string, got {name!r}")
    try:
        validate_event_name(name)
    except (TypeError, ValueError) as error:
        raise TypeError(f"{where}: depot `{name}`: {error}") from None
    return name


class ReadBy(enum.Enum):
    """When a depot's Parcel counts as read (decision notes 104 and 107).

    Only copies of DAGs not paused are counted, but a copy that was read always counts.
    """

    ALL = "all"
    """Once every counted copy is read: ``partly_read`` before, ``partly_read_final`` if the
    rest expire (the default)."""
    AT_LEAST_ONE = "at_least_one"
    """At the first counted copy read; never ``partly_read``."""


@dataclass(frozen=True, slots=True)
class Contact:
    """``to=Contact("billing")``: an address by a name of the deployment's own.

    ``[parcels.contacts] billing = "acme-eu/prod-eu"``: so a DAG sends alike in each
    environment. One missing is an error on the DAG when the master validates its parse.

    Attributes:
        name: The contact's name: ASCII letters, digits, ``-`` and ``_``.
    """

    name: str

    def __post_init__(self) -> None:
        """Checks the name.

        Raises:
            TypeError: For one that isn't a name.
        """
        if not isinstance(self.name, str) or not _is_name(self.name):
            raise TypeError(
                f"Contact({self.name!r}): a contact's name is ASCII letters, digits, `-` and "
                f"`_`, at most {NAME_MOST} characters"
            )


# Every `Depot(...)` made in this process, by name, where it was first declared and its rule: a
# second of a name reading it otherwise is an error naming both (decision note 121).
_DECLARED: dict[str, tuple[str, int, ReadBy]] = {}


@dataclass(frozen=True, slots=True, eq=False)
class Depot:
    """A depot of this deployment: ``orders = Depot("orders")``.

    A deployment has one depot of a name, however many declarations of it there are; they must
    read it alike (decision note 121): declaring it once and importing it is easiest.

    Each DAG reads it through one reader, ``orders.parcels("acme-us/*")``. A ``Depot`` of the
    same name read otherwise is an error: at definition in one process, and when the master
    validates a parse's files; across roots' parses the depot is then read ``ReadBy.ALL``,
    shown as a problem (decision note 124).

    Attributes:
        name: Its name: as an event's, ASCII letters, digits, ``-``, ``.`` and ``_``.
        read: When a Parcel counts as read: ``ReadBy.ALL`` (the default) or
            ``ReadBy.AT_LEAST_ONE``.
    """

    name: str
    read: ReadBy = ReadBy.ALL
    _file: str = field(init=False, repr=False)
    _line: int = field(init=False, repr=False)

    def __post_init__(self) -> None:
        """Checks the name and the rule, and that no ``Depot`` of its name reads otherwise.

        Raises:
            TypeError: For a name or a rule that isn't one.
            ValueError: For a ``Depot`` of the name read another way, naming both places.
        """
        _check_depot(self.name, "Depot")
        if not isinstance(self.read, ReadBy):
            raise TypeError(f"Depot `{self.name}`: `read` is a ReadBy, got {self.read!r}")
        # The frame writing `Depot(...)`: this method's caller is the dataclass's __init__.
        frame = sys._getframe(2)
        here = (frame.f_code.co_filename, frame.f_lineno)
        object.__setattr__(self, "_file", here[0])
        object.__setattr__(self, "_line", here[1])
        earlier = _DECLARED.get(self.name)
        # A depot is one in a deployment, read one way: declarations of it may be several, but
        # alike (decision note 121).
        if earlier is not None and earlier[2] != self.read:
            raise ValueError(
                f"Depot `{self.name}` is declared read {earlier[2].value} at "
                f"{earlier[0]}:{earlier[1]} and read {self.read.value} at {here[0]}:{here[1]}: "
                "a depot is one in a deployment, read one way; declare it alike (one declaration "
                "imported where it is read is easiest)"
            )
        # The first place kept: an error names where the rule was first given.
        _DECLARED.setdefault(self.name, (*here, self.read))

    @property
    def declared(self) -> Declared:
        """Where it is declared, as a DAG's location has its file."""
        return Declared(location_for(self._file).path, self._line)

    def parcels(
        self,
        sender: str | Sequence[str],
        *,
        key: object = None,
        in_reply_to: object = None,
        all: bool = False,
        most: int = READER_MOST,
        settled_by: object = None,
    ) -> ParcelReader:
        """The DAG's reader of this depot: which Parcels it takes (decision note 104).

        Args:
            sender: Whose: ``acme-us/prod-us``, ``acme-us/*``, ``*/prod-us``, ``*/*``, or a
                list of them.
            key: Only Parcels of this key: a string or a reference.
            in_reply_to: Only those referring to this Parcel ID.
            all: Every unread match, at most ``most``, as a list; else the oldest one.
            most: With ``all``, the most taken at once.
            settled_by: The step whose success has what it takes read at the run's end, even
                when the run fails; comes after its use. Without it, the run's success.

        Returns:
            The reader: a trigger, ``wait_for(...)``'s, a task's ``parcels=`` or a sensor's
            ``wait_for=``.
        """
        senders = (sender,) if isinstance(sender, str) else tuple(sender)
        where = f"Depot `{self.name}`.parcels"
        if not senders:
            raise TypeError(f"{where}: give the senders it takes ({SENDER_FORMS})")
        return ParcelReader(
            tuple(_check_sender(s, where) for s in senders),
            key,
            in_reply_to,
            all=all,
            most=most,
            settled_by=settled_by,
            depot=self,
        )


@dataclass(frozen=True, slots=True)
class ParcelReader(Trigger):
    """A reader of a depot or of a sent Parcel's replies.

    ``orders.parcels(...)``, ``sent.replies(...)``.

    As a trigger, ``Dag(trigger=orders.parcels("acme-us/*"))`` starts a run per Parcel, taken
    as the run is created; ``wait_for(orders.parcels(...))`` is a step the master ends when one
    comes. A DAG reads a depot (or a reply box) through one reader.
    """

    senders: tuple[str, ...]
    key: object = None
    in_reply_to: object = None
    all: bool = field(default=False, kw_only=True)
    most: int = field(default=READER_MOST, kw_only=True)
    settled_by: object = field(default=None, kw_only=True)
    depot: Depot | None = field(default=None, kw_only=True)
    replies_of: str | None = field(default=None, kw_only=True)

    def __post_init__(self) -> None:
        """Checks ``most`` and ``settled_by``.

        Raises:
            TypeError: For a ``most`` that isn't a whole number above 0, an ``all`` that isn't
                a bool, or a ``settled_by`` that isn't a step.
        """
        where = self.shown
        if not isinstance(self.all, bool):
            raise TypeError(f"{where}: `all` is True or False, got {self.all!r}")
        if (
            isinstance(self.most, bool)
            or not isinstance(self.most, int)
            or not 1 <= self.most <= READER_MOST
        ):
            raise TypeError(
                f"{where}: `most` is a whole number from 1 to {READER_MOST}, got {self.most!r}"
            )
        if self.settled_by is not None and not isinstance(self.settled_by, Output):
            raise TypeError(
                f"{where}: `settled_by` is a step of the DAG (its handle), got {self.settled_by!r}"
            )

    @property
    def shown(self) -> str:
        """The reader, for messages."""
        if self.depot is not None:
            return f"Depot `{self.depot.name}`.parcels"
        return f"`{self.replies_of}`.replies"

    @property
    def ref(self) -> ReaderRef:
        """Which reader, as DAG JSON names it."""
        if self.depot is not None:
            return ReaderRef(depot=self.depot.name)
        return ReaderRef(replies=self.replies_of)

    def _check_literal(self, name: str, literal: object, given: object) -> None:
        """Refuses a literal ``key`` or ``in_reply_to`` the run couldn't read or match by.

        Raises:
            TypeError: For one that isn't a string.
            ValueError: For an empty one, or a key breaking a Parcel key's rules.
        """
        if not isinstance(literal, str):
            raise TypeError(f"{self.shown}: `{name}` is a string, got {given!r}")
        if literal == "":
            # As the run reads it: an empty key would fail every run, and match no Parcel as a
            # trigger's.
            raise ValueError(f"{self.shown}: `{name}` can't be empty")
        if name == "key" and (problem := key_problem(literal)) is not None:
            # As a Parcel's key: one breaking its rules would match none (agy's second review of
            # M5.5d1 and d3).
            raise ValueError(f"{self.shown}: {problem}")

    def use(self, builder: _build.DagBuilder, used_by: str, step: str | None) -> None:
        """Records this reader as the DAG's reader of its depot or reply box.

        Args:
            builder: The DAG.
            used_by: What uses it, for messages.
            step: The step using it; ``None`` for the trigger.

        Raises:
            TypeError: For a key or ``in_reply_to`` that is neither a string nor a reference,
                or a reference given to the trigger (no run exists yet to read it), or an
                ``in_reply_to`` string that isn't a Parcel ID.
        """
        upstream: list[_build.Upstream] = []
        values: list[Value | None] = []
        for name, given in (("key", self.key), ("in_reply_to", self.in_reply_to)):
            if given is None:
                values.append(None)
                continue
            value = _build.to_value(given, f"{self.shown} {name}", upstream)
            if isinstance(value, LiteralValue):
                self._check_literal(name, value.value, given)
            if step is None and not isinstance(value, LiteralValue):
                raise TypeError(
                    f"{self.shown}: as the trigger, its `{name}` is a string: no run exists yet "
                    "to read a reference for"
                )
            if name == "in_reply_to" and isinstance(value, LiteralValue):
                # Written as stored: a Parcel ID matches its canonical form (agy's second
                # review of M5.5d2: an upper-case ID matched nothing on SQLite).
                value = LiteralValue(_parcel_id(str(value.value), f"{self.shown}: `in_reply_to`"))
            values.append(value)
        if step is not None:
            for up, on in dict.fromkeys(upstream):
                builder.add_edge(up, step, EdgeKind.DATA, on)
            if self.replies_of is not None:
                # A reply box's reader comes after its Parcel, as the master checks: once it was
                # delivered (or read), as a plain `>>` from it means (decision 324).
                builder.add_edge(str(self.replies_of), step, EdgeKind.ORDER)
        settled_by = None
        if self.settled_by is not None:
            settled_by = _build.task_ids_of(self.settled_by, "settled_by")[0]
        spec = ReaderSpec(
            senders=self.senders,
            key=values[0],
            in_reply_to=values[1],
            all=self.all,
            most=self.most,
            settled_by=settled_by,
        )
        if self.depot is not None:
            entry: DagDepot | DagReplies = DagDepot(
                self.depot.name, self.depot.read.value, self.depot.declared, spec
            )
            key = ("depot", self.depot.name)
        else:
            entry = DagReplies(str(self.replies_of), spec)
            key = ("replies", str(self.replies_of))
        builder.use_reader(key, _build.ReaderUse(entry, used_by, step))

    def to_model(self) -> ParcelsTrigger:
        """The trigger in DAG JSON (the reader itself is recorded by the DAG).

        Returns:
            The depot it reads.

        Raises:
            ValueError: For a reply box's reader: replies come to a run that sent, never start
                one.
        """
        if self.depot is None:
            raise ValueError(
                f"{self.shown} can't start runs: a reply comes to the run that sent its Parcel; "
                "read it there with wait_for(sent.replies())"
            )
        return ParcelsTrigger(self.depot.name)


@dataclass(frozen=True, slots=True)
class ReceivedParcel[T = Json]:
    """A Parcel a reader took: what a wait, a trigger's run or a task is handed.

    Attributes:
        id: Its ID, as its sender gave it.
        sender: Who sent it: ``federation/sender``, an address to reply to.
        depot: The depot it came to; ``None`` for a reply.
        key: Its key, the author's own.
        in_reply_to: The Parcel it refers to.
        data: Its data.
        received_at: When this deployment stored it.
    """

    # No defaults: schedr writes every field.
    id: str
    sender: str
    depot: str | None
    key: str | None
    in_reply_to: str | None
    data: T
    received_at: datetime

    def reply(
        self,
        data: object = None,
        *,
        key: str | None = None,
        wait_for: str | None = None,
        annotations: Mapping[str, str] | None = None,
    ) -> str:
        """Answers it from a task: a new Parcel to its sender, ``in_reply_to`` its ID.

        Sent as :func:`schedr.parcel` sends (`parcels/replies/reply`): queued, repeated until
        its receipt, the same ID when the task is retried.

        Args:
            data: The reply's data, JSON.
            key: Its key, your own.
            wait_for: ``"read"`` to repeat it until read; ``"delivered"`` by default.
            annotations: Texts by name for the programs carrying it on a bus.

        Returns:
            The reply's ID, once it is queued.
        """
        from schedr.api import Client  # noqa: PLC0415 (the API only when a task replies)

        return Client().parcel(
            None,
            None,
            data,
            key=key,
            reply_to=self.id,
            wait_for=wait_for,
            annotations=annotations,
        )

    def refuse(self, reason: str) -> None:
        """Refuses it from a task: its sender is told ``refused`` with ``reason``, not ``read``.

        This DAG's copy of it, held by this run, is done: never returned unread or tried again,
        whatever the run ends with. Applied as the run ends (`parcels/depots/refused`); refused
        again, the first reason stays.

        Args:
            reason: Why, for its sender: printable, 200 characters at most.

        Raises:
            ApiError: For a Parcel this run doesn't hold, or a reason over the limit.
        """
        from schedr.api import Client  # noqa: PLC0415 (the API only when a task refuses)

        Client().refuse_parcel(self.id, reason, sender=self.sender)

    async def arefuse(self, reason: str) -> None:
        """:meth:`refuse` from a coroutine: run in a thread, the loop goes on meanwhile.

        Args:
            reason: Why, for its sender: printable, 200 characters at most.
        """
        import asyncio  # noqa: PLC0415 (only a coroutine refusing needs it)

        await asyncio.to_thread(self.refuse, reason)

    async def areply(
        self,
        data: object = None,
        *,
        key: str | None = None,
        wait_for: str | None = None,
        annotations: Mapping[str, str] | None = None,
    ) -> str:
        """:meth:`reply` from a coroutine: run in a thread, the loop goes on meanwhile.

        Args:
            data: The reply's data, JSON.
            key: Its key, your own.
            wait_for: ``"read"`` to repeat it until read; ``"delivered"`` by default.
            annotations: Texts by name for the programs carrying it on a bus.

        Returns:
            The reply's ID, once it is queued.
        """
        import asyncio  # noqa: PLC0415 (only a coroutine replying needs it)

        return await asyncio.to_thread(
            self.reply, data, key=key, wait_for=wait_for, annotations=annotations
        )


class Delivered(Data, frozen=True):
    """A ``Parcel`` node's end once a depot stored the Parcel (its sender told ``delivered``).

    Attributes:
        id: The Parcel's ID.
    """

    id: str


class Read(Data, frozen=True):
    """A ``Parcel(wait_for=Read)`` node's end once its depot's read rule is met.

    Attributes:
        id: The Parcel's ID.
    """

    id: str


class PartlyRead(Data, frozen=True):
    """A ``Parcel(wait_for=Read)`` node's end: some copies read, none counted left open.

    Its receipt was ``partly_read_final``: it will never be ``Read`` (DN113).

    Attributes:
        id: The Parcel's ID.
    """

    id: str


class Refused(Data, frozen=True):
    """A ``Parcel(wait_for=Read)`` node's end: a reading run refused it, and none read it.

    Grey, the run successful, as ``TimedOut``: an answer, not a failure (decision 557).

    Attributes:
        id: The Parcel's ID.
        reason: Why, as the refusing task said it.
    """

    id: str
    reason: str


class Sent(Protocol):
    """What type checkers read a ``Parcel`` node as.

    Its outcome, by ``.on(...)``, and its replies' reader.

    At run time it is a :class:`SentParcel`. It isn't any of its outcomes, so a task taking one
    says which: ``note(sent.on(Read))``.
    """

    @overload
    def on[U](self, kind: type[U], /) -> U: ...
    @overload
    def on[U, V](self, kind: type[U], other: type[V], /) -> U | V: ...
    @overload
    def on[U, V, W](self, kind: type[U], other: type[V], third: type[W], /) -> U | V | W: ...
    @overload
    def on[U, V, W, X](
        self, kind: type[U], other: type[V], third: type[W], fourth: type[X], /
    ) -> U | V | W | X: ...
    def on(self, *kinds: object) -> object:
        """Narrows to its outcomes' classes (see ``Output.on``)."""
        ...

    def replies(
        self,
        *,
        key: object = None,
        all: bool = False,
        most: int = READER_MOST,
        settled_by: object = None,
    ) -> ParcelReader:
        """The reader of its replies (see ``SentParcel.replies``)."""
        ...

    def __rshift__(self, other: object, /) -> object:
        """``self >> other``: ``other`` runs after it."""
        ...

    def __rrshift__(self, other: object, /) -> Self:
        """``[a, b] >> self``: it runs after the tasks in the list."""
        ...


class SentParcel(Output[Delivered | Read | PartlyRead | Refused | TimedOut]):
    """A ``Parcel`` node's handle: its outcome, and the reader of its replies."""

    __slots__ = ()

    def replies(
        self,
        *,
        key: object = None,
        all: bool = False,
        most: int = READER_MOST,
        settled_by: object = None,
    ) -> ParcelReader:
        """The reader of this Parcel's replies (decision note 104), open while its run lives.

        Args:
            key: Only replies of this key.
            all: Every unread reply, at most ``most``, as a list; else the oldest one.
            most: With ``all``, the most taken at once.
            settled_by: The step whose success has what it takes read at the run's end, even
                when the run fails. Without it, the run's success.

        Returns:
            The reader, for ``wait_for(...)`` or a task's ``parcels=``.
        """
        return ParcelReader(
            (),
            key,
            None,
            all=all,
            most=most,
            settled_by=settled_by,
            replies_of=_build.task_ids_of(self, "replies")[0],
        )


def _free_id(builder: _build.DagBuilder, base: str) -> str:
    """A task ID from ``base``, numbered from the second on."""
    clean = "".join(c if c.isalnum() or c in "_-" else "_" for c in base)
    task_id = builder.qualified(clean)
    number = 1
    while task_id in builder.tasks:
        number += 1
        task_id = builder.qualified(f"{clean}_{number}")
    return task_id


def wait_for_parcels(
    reader: ParcelReader, *, max_wait: timedelta | None = None, task_id: str | None = None
) -> Waited[ReceivedParcel[Json]]:
    """``wait_for(orders.parcels(...))``: a step the master ends when its reader takes a Parcel.

    No worker and no slot; it takes it when its turn comes. Its value is the Parcel (a list
    with ``all=True``); ``TimedOut`` after ``max_wait``.

    Args:
        reader: The DAG's reader of a depot or of a sent Parcel's replies.
        max_wait: How long it waits; the master's ``[sensors] default_max_wait`` if not given.
        task_id: Its ID; ``wait_for_<depot>`` (or ``<parcel>_replies``), numbered from the
            second on, if not given.

    Returns:
        The step's output: the Parcel, read as its value, or ``TimedOut``.
    """
    builder = _build.require_active("wait_for")
    base = (
        f"wait_for_{reader.depot.name}"
        if reader.depot is not None
        else f"{reader.replies_of}_replies"
    )
    node = builder.qualified(task_id) if task_id is not None else _free_id(builder, base)
    value: object = list[ReceivedParcel[Json]] if reader.all else ReceivedParcel[Json]
    spec = _outcomes.OutcomeSpec(
        names=(_outcomes.SUCCESS_NAME, _outcomes.TIMED_OUT_NAME),
        timed_out=True,
        value=value,
    )
    builder.add_task(
        node,
        WaitForParcelsKind(reader.ref),
        describe(value | TimedOut),
        _build.TaskOptions(max_wait=max_wait),
        outcomes=spec,
        outcome_types={
            _outcomes.SUCCESS_NAME: describe(value),
            _outcomes.TIMED_OUT_NAME: describe(TimedOut),
        },
    )
    reader.use(builder, f"step `{node}`", node)
    return Output(node, dag=builder)  # type: ignore[return-value]


def _address(
    to: object, depot: str | None, reply_to: object, upstream: list[_build.Upstream]
) -> tuple[dict[str, object], str]:
    """A ``Parcel``'s address as its kind's fields, and the base of its default ID.

    Raises:
        TypeError: For a missing or doubled address, or a ``to`` or ``depot`` that isn't one.
    """
    common: dict[str, object] = {}
    if reply_to is not None:
        if to is not None or depot is not None:
            raise TypeError(
                "Parcel: a reply goes to the answered Parcel's sender: give `reply_to` alone, "
                "without `to` or `depot`"
            )
        common["reply_to"] = _build.to_value(reply_to, "Parcel reply_to", upstream)
        base = "reply"
    else:
        if to is None or depot is None:
            raise TypeError(
                "Parcel: give `to=` and `depot=` (where it goes), or `reply_to=` for a reply"
            )
        common["depot"] = _check_depot(depot, "Parcel")
        if isinstance(to, Contact):
            common["contact"] = to.name
        elif isinstance(to, str):
            common["address"] = _check_address(to, "Parcel")
        elif _build.is_reference(to):
            common["to_value"] = _build.to_value(to, "Parcel to", upstream)
        else:
            raise TypeError(
                "Parcel: `to` is `federation/sender`, a Contact or a reference to an address, "
                f"got {to!r}"
            )
        base = f"parcel_{depot}"
    return common, base


def Parcel(  # noqa: N802 (a node, named as one; the documented arguments)
    *,
    data: object,
    to: str | Contact | object = None,
    depot: str | None = None,
    reply_to: object = None,
    key: object = None,
    in_reply_to: object = None,
    annotations: Mapping[str, object] | None = None,
    wait_for: type[Delivered] | type[Read] = Delivered,
    max_wait: timedelta | None = None,
    task_id: str | None = None,
) -> Sent:
    """A node the master sends a Parcel by and holds, without a worker or a slot.

    ``Parcel(to="acme-eu/prod-eu", depot="orders", data=order)``, or a reply,
    ``Parcel(reply_to=answer, data=...)`` with ``answer`` a received Parcel upstream. It ends
    ``Delivered`` (or ``Read``, with ``wait_for=Read``; ``PartlyRead`` waiting for it on a
    ``partly_read_final`` receipt, some copies read and the rest expired or refused; or
    ``Refused``, a reading run refusing it and none reading it, grey), else ``TimedOut``
    at ``max_wait``, grey, the run successful; route it with ``.on(...)``.

    Args:
        data: Its data: JSON, or a reference.
        to: The deployment: ``"federation/sender"``, a ``Contact``, or a reference to an
            address (a received Parcel's ``sender``). Not with ``reply_to``.
        depot: Its depot there. Not with ``reply_to``.
        reply_to: For a reply: the received Parcel it answers, upstream.
        key: Its key, the author's own: a string or a reference.
        in_reply_to: The Parcel it refers to: an ID or a reference.
        annotations: Texts by name for the programs carrying it on a bus, never given to the
            receiving deployment: 32 at most, a name as an event's, each a string (1,024 bytes
            at most) or a reference to one.
        wait_for: ``Delivered`` (the default) or ``Read``.
        max_wait: How long it waits; the master's ``[sensors] default_max_wait`` if not given.
        task_id: Its ID; ``parcel_<depot>`` (``reply`` for a reply), numbered from the second
            on, if not given.

    Returns:
        Its handle: its outcome, and ``.replies()``.

    Raises:
        TypeError: For a missing or doubled address, a ``to`` or ``depot`` that isn't one, or
            a ``wait_for`` that is neither ``Delivered`` nor ``Read``.
    """
    builder = _build.require_active("Parcel")
    if wait_for is not Delivered and wait_for is not Read:
        raise TypeError(f"Parcel: `wait_for` is Delivered or Read, got {wait_for!r}")
    upstream: list[_build.Upstream] = []
    if reply_to is not None and in_reply_to is not None:
        # Its `reply_to` is what it answers (agy's review of M5.5d1 and d3: one beside it was
        # dropped).
        raise TypeError("Parcel: a reply's `in_reply_to` is its `reply_to`: give only that")
    common, base = _address(to, depot, reply_to, upstream)
    for name, given in (("key", key), ("in_reply_to", in_reply_to)):
        if given is None:
            continue
        value = _build.to_value(given, f"Parcel {name}", upstream)
        if isinstance(value, LiteralValue) and not isinstance(value.value, str):
            raise TypeError(f"Parcel: `{name}` is a string or a reference, got {given!r}")
        if name == "in_reply_to" and isinstance(value, LiteralValue):
            value = LiteralValue(_parcel_id(str(value.value), "Parcel: `in_reply_to`"))
        # A Parcel's key as an event's: refused here, not by the master or the receiver
        # (agy's second review of M5.5d1 and d3).
        if (
            name == "key"
            and isinstance(value, LiteralValue)
            and (problem := key_problem(str(value.value))) is not None
        ):
            raise TypeError(f"Parcel: {problem}")
        common[name] = value
    annotated = _annotations({} if annotations is None else annotations, upstream)
    node = builder.qualified(task_id) if task_id is not None else _free_id(builder, base)
    members: tuple[type, ...] = (
        (Delivered, TimedOut) if wait_for is Delivered else (Read, PartlyRead, Refused, TimedOut)
    )
    spec = _outcomes.OutcomeSpec(
        names=tuple(_outcomes.member_name(m) for m in members), classes=members
    )
    union: object = members[0]
    for member in members[1:]:
        union = union | member
    builder.add_task(
        node,
        ParcelKind(
            data=_build.to_value(data, "Parcel data", upstream),
            annotations=annotated,
            wait_for="read" if wait_for is Read else "delivered",
            **common,  # type: ignore[arg-type]
        ),
        describe(union),
        _build.TaskOptions(max_wait=max_wait),
        outcomes=spec,
        outcome_types={_outcomes.member_name(m): describe(m) for m in members},
    )
    for up, on in dict.fromkeys(upstream):
        builder.add_edge(up, node, EdgeKind.DATA, on)
    return SentParcel(node, dag=builder)  # type: ignore[return-value]


def _annotations(given: Mapping[str, object], upstream: list[_build.Upstream]) -> dict[str, Value]:
    """A node's annotations (decision 556), refused where they are given, as its key is.

    Raises:
        TypeError: For one over a limit, a name that isn't an event name's, or a value that is
            neither a string nor a reference.
    """
    if not isinstance(given, Mapping):
        raise TypeError(f"Parcel: annotations are a mapping of names to texts, got {given!r}")
    values: dict[str, Value] = {}
    texts: dict[object, object] = {}
    for name, what in given.items():
        value = _build.to_value(what, f"Parcel annotations[{name!r}]", upstream)
        if isinstance(value, LiteralValue):
            texts[name] = value.value
        elif isinstance(value, RefValue) and not isinstance(value.reference, SecretRef):
            texts[name] = ""  # read for the run, and checked then
        else:
            raise TypeError(
                f"Parcel: annotation `{name}` is a string or a reference to one, never a secret "
                f"or a t-string, got {what!r}"
            )
        values[name] = value
    if (problem := annotations_problem(texts)) is not None:
        raise TypeError(f"Parcel: {problem}")
    return values


def _parcel_id(text: str, where: str) -> str:
    """A Parcel ID given as text: a UUID, else refused where it is given.

    Raises:
        TypeError: If it isn't one.
    """
    try:
        return str(uuid.UUID(text))
    except ValueError:
        raise TypeError(f"{where}: `{text}` isn't a Parcel ID (a UUID)") from None
