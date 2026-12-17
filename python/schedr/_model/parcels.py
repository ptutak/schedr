"""Parcels in DAG JSON (decision 549): a DAG's depots and reply boxes, read through one reader each.

Mirrors ``schedr_model::parcels`` and the Parcel kinds of ``schedr_model::task``: a DAG lists the
depots it reads, each with its one reader (decision note 104: a second can't be written), and
the reply boxes of its ``Parcel`` nodes it reads; the trigger, a wait, a task's ``parcels=`` and a
sensor's ``wait_for=`` name a reader by its depot or by its ``Parcel`` node.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from schedr._model.values import Reference, Value

READER_MOST = 1000
"""The most Parcels a reader with ``all=True`` takes at once by default."""


@dataclass(frozen=True, slots=True)
class Declared:
    """Where a ``Depot(...)`` is declared.

    Two of one name in a deployment are an error naming both (decision note 105).

    Attributes:
        file: The file, as the DAG's location has it.
        line: Its line, from 1.
    """

    file: str
    line: int

    def to_json(self) -> dict[str, Any]:
        """As DAG JSON.

        Returns:
            ``{"file": ..., "line": ...}``.
        """
        return {"file": self.file, "line": self.line}


@dataclass(frozen=True, slots=True)
class ReaderSpec:
    """A reader of a depot or a reply box: which Parcels it takes (decision note 104).

    Attributes:
        senders: The senders it accepts (``acme-us/*``, ...); a reply box's: none written.
        key: Only Parcels of this key: a literal or resolved for the run.
        in_reply_to: Only replies to this Parcel ID.
        all: Every unread match, at most ``most``, as a list; else the oldest one.
        most: With ``all``, the most taken at once.
        settled_by: The step settling what it takes; ``None``: the run's end.
    """

    senders: tuple[str, ...] = ()
    key: Value | None = None
    in_reply_to: Value | None = None
    all: bool = False
    most: int = READER_MOST
    settled_by: str | None = None

    def references(self) -> list[Reference]:
        """Its key's and ``in_reply_to``'s references.

        Returns:
            Those of each that is set.
        """
        return [
            reference
            for value in (self.key, self.in_reply_to)
            if value is not None
            for reference in value.references()
        ]

    def to_json(self) -> dict[str, Any]:
        """As DAG JSON.

        Returns:
            What is set, ``most`` always.
        """
        result: dict[str, Any] = {}
        if self.senders:
            result["senders"] = list(self.senders)
        if self.key is not None:
            result["key"] = self.key.to_json()
        if self.in_reply_to is not None:
            result["in_reply_to"] = self.in_reply_to.to_json()
        if self.all:
            result["all"] = True
        result["most"] = self.most
        if self.settled_by is not None:
            result["settled_by"] = self.settled_by
        return result


@dataclass(frozen=True, slots=True)
class DagDepot:
    """A depot a DAG reads, with its one reader.

    Attributes:
        name: The depot's name.
        read_by: Its declaration's read rule: ``"all"`` or ``"at_least_one"``.
        declared: Where it is declared.
        reader: The DAG's reader of it.
    """

    name: str
    read_by: str
    declared: Declared
    reader: ReaderSpec

    def to_json(self) -> dict[str, Any]:
        """As DAG JSON.

        Returns:
            ``{"name": ..., "read_by": ..., "declared": ..., "reader": ...}``.
        """
        return {
            "name": self.name,
            "read_by": self.read_by,
            "declared": self.declared.to_json(),
            "reader": self.reader.to_json(),
        }


@dataclass(frozen=True, slots=True)
class DagReplies:
    """The reply box of a ``Parcel`` node a DAG reads, with its one reader.

    Attributes:
        parcel: The ``Parcel`` node.
        reader: The reader.
    """

    parcel: str
    reader: ReaderSpec

    def to_json(self) -> dict[str, Any]:
        """As DAG JSON.

        Returns:
            ``{"parcel": ..., "reader": ...}``.
        """
        return {"parcel": self.parcel, "reader": self.reader.to_json()}


@dataclass(frozen=True, slots=True)
class ReaderRef:
    """Which of the DAG's readers a trigger, a wait, a sensor or a task uses.

    A depot's, or a ``Parcel`` node's replies'.

    Attributes:
        depot: The depot; or ``replies``.
        replies: The ``Parcel`` node whose replies; or ``depot``.
    """

    depot: str | None = None
    replies: str | None = None

    def __post_init__(self) -> None:
        """Checks exactly one is given.

        Raises:
            ValueError: For both or neither.
        """
        if (self.depot is None) == (self.replies is None):
            raise ValueError("a reader is a depot's or a Parcel's replies', exactly one")

    def to_json(self) -> dict[str, str]:
        """As DAG JSON.

        Returns:
            ``{"depot": ...}`` or ``{"replies": ...}``.
        """
        if self.depot is not None:
            return {"depot": self.depot}
        return {"replies": str(self.replies)}


@dataclass(frozen=True)
class TaskParcels:
    """``@task(parcels=orders.parcels(...))``: the reader whose Parcels the first attempt takes.

    Attributes:
        reader: Which of the DAG's readers.
        param: The parameter given them (the function's first).
        max_wait_ms: How long its first attempt waits for them; ``None``: the master's default.
    """

    reader: ReaderRef
    param: str
    max_wait_ms: int | None = None

    def to_json(self) -> dict[str, Any]:
        """The DAG JSON form.

        Returns:
            ``{"reader": ..., "param": ...}``, with ``max_wait_ms`` when set.
        """
        result: dict[str, Any] = {"reader": self.reader.to_json(), "param": self.param}
        if self.max_wait_ms is not None:
            result["max_wait_ms"] = self.max_wait_ms
        return result


@dataclass(frozen=True, slots=True)
class ParcelsTrigger:
    """``trigger=orders.parcels(...)``: a run per Parcel the DAG's reader of the depot takes.

    Attributes:
        depot: The depot.
    """

    depot: str

    def to_json(self) -> dict[str, Any]:
        """The trigger as DAG JSON.

        Returns:
            ``{"kind": "parcels", "depot": ...}``.
        """
        return {"kind": "parcels", "depot": self.depot}


@dataclass(frozen=True, slots=True)
class WaitForParcelsKind:
    """``wait_for(orders.parcels(...))``: waits for a Parcel the DAG's reader takes.

    Ended by the master, with no process and no slot.

    Attributes:
        reader: Which reader.
        max_wait_ms: How long it waits; ``None``: the master's ``[sensors] default_max_wait``.
    """

    reader: ReaderRef
    max_wait_ms: int | None = None

    def references(self) -> list[Reference]:
        """None: the reader's are the DAG's reader's.

        Returns:
            An empty list.
        """
        return []

    def to_json(self) -> dict[str, Any]:
        """The kind as DAG JSON.

        Returns:
            ``{"kind": "wait_for_parcels", "reader": ...}``, with ``max_wait_ms`` when set.
        """
        result: dict[str, Any] = {"kind": "wait_for_parcels", "reader": self.reader.to_json()}
        if self.max_wait_ms is not None:
            result["max_wait_ms"] = self.max_wait_ms
        return result


@dataclass(frozen=True, slots=True)
class ParcelKind:
    """``Parcel(...)``: sends a Parcel, carried out by the master.

    Held until its sender is told what it waits for.

    Attributes:
        data: Its data: a literal or from upstream.
        depot: The addressed depot; ``None`` for a reply.
        address: ``to=`` written out (``federation/sender``); or ``contact`` or ``to_value``.
        contact: ``to=Contact(...)``'s name, from ``[parcels.contacts]``.
        to_value: ``to=`` from upstream.
        reply_to: For a reply: the received Parcel it answers, from upstream.
        key: Its key.
        in_reply_to: The Parcel it refers to.
        annotations: Texts by name for programs carrying it on a bus (decision 556).
        wait_for: ``"delivered"`` or ``"read"``.
        max_wait_ms: How long it waits; ``None``: the master's ``[sensors] default_max_wait``.
    """

    data: Value
    depot: str | None = None
    address: str | None = None
    contact: str | None = None
    to_value: Value | None = None
    reply_to: Value | None = None
    key: Value | None = None
    in_reply_to: Value | None = None
    annotations: dict[str, Value] = field(default_factory=dict)
    wait_for: str = "delivered"
    max_wait_ms: int | None = None

    def references(self) -> list[Reference]:
        """The references of its data, key, ``in_reply_to``, annotations and address.

        Returns:
            Those of each that is set.
        """
        values = (
            self.data,
            self.key,
            self.in_reply_to,
            *self.annotations.values(),
            self.to_value,
            self.reply_to,
        )
        return [ref for value in values if value is not None for ref in value.references()]

    def _address_json(self) -> dict[str, Any]:
        """Where it goes, as DAG JSON."""
        if self.reply_to is not None:
            return {"reply_to": self.reply_to.to_json()}
        to: dict[str, Any]
        if self.address is not None:
            to = {"address": self.address}
        elif self.contact is not None:
            to = {"contact": self.contact}
        elif self.to_value is not None:
            to = {"value": self.to_value.to_json()}
        else:
            raise ValueError("a Parcel goes to a deployment's depot, or is a reply")
        return {"to": {"to": to, "depot": self.depot}}

    def to_json(self) -> dict[str, Any]:
        """The kind as DAG JSON.

        Returns:
            ``{"kind": "parcel", "address": ..., "data": ...}``, with what else is set.
        """
        result: dict[str, Any] = {
            "kind": "parcel",
            "address": self._address_json(),
            "data": self.data.to_json(),
        }
        if self.key is not None:
            result["key"] = self.key.to_json()
        if self.in_reply_to is not None:
            result["in_reply_to"] = self.in_reply_to.to_json()
        if self.annotations:
            result["annotations"] = {k: v.to_json() for k, v in self.annotations.items()}
        if self.wait_for != "delivered":
            result["wait_for"] = self.wait_for
        if self.max_wait_ms is not None:
            result["max_wait_ms"] = self.max_wait_ms
        return result
