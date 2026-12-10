"""A DAG in DAG JSON: what the runner sends after parsing a DAG file.

Mirrors ``schedr-model`` (``dag.rs``).
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any

from schedr._model.ids import IdError, validate_dag_id, validate_task_id
from schedr._model.notify import NotifyEntry
from schedr._model.parcels import DagDepot, DagReplies
from schedr._model.tasks import Task
from schedr._model.timestamps import format_optional_timestamp
from schedr._model.trigger import NoTrigger, Trigger
from schedr._model.types import TypeDesc
from schedr._model.version import SchedrVersion


@dataclass(frozen=True, slots=True)
class DagLocation:
    """Where a DAG is defined: a DAG root and a file path relative to it.

    Attributes:
        root: The root's name.
        path: The file's path relative to the root, with ``/`` separators.
    """

    root: str
    path: str

    def to_json(self) -> dict[str, Any]:
        """The location as DAG JSON.

        Returns:
            ``{"root": ..., "path": ...}``.
        """
        return {"root": self.root, "path": self.path}


class EdgeKind(StrEnum):
    """Why one task depends on another."""

    DATA = "data"
    """The downstream task takes the upstream task's output."""

    ORDER = "order"
    """An order-only dependency (``>>``)."""

    REQUIREMENT = "requirement"
    """A resource's setup to a user: it can stop the user, never make it run."""

    SELECTION = "selection"
    """From a ``@branch`` task: taken when the branch chose the downstream task."""


@dataclass(frozen=True, slots=True)
class Edge:
    """A dependency: ``to`` runs after ``from_``.

    Attributes:
        from_: The upstream task's ID.
        to: The downstream task's ID.
        kind: Why the dependency exists.
        on: The upstream outcomes it is taken on (``.on(...)``); empty for any.
    """

    from_: str
    to: str
    kind: EdgeKind
    on: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validates both task IDs.

        Raises:
            IdError: If either is invalid.
        """
        validate_task_id(self.from_)
        validate_task_id(self.to)

    def to_json(self) -> dict[str, Any]:
        """The edge as DAG JSON.

        Returns:
            ``{"from": ..., "to": ..., "kind": ..., "on": [...]}`` (``on`` only if not empty).
        """
        result: dict[str, Any] = {"from": self.from_, "to": self.to, "kind": self.kind.value}
        if self.on:
            result["on"] = list(self.on)
        return result


@dataclass(frozen=True, slots=True)
class Group:
    """A group of tasks (decision 64): a name for some of a DAG's tasks, for the UI and API.

    Attributes:
        id: The group's ID (``load``, ``load.eu`` when nested).
        parent: The group it is nested in, if any.
    """

    id: str
    parent: str | None = None

    def to_json(self) -> dict[str, Any]:
        """The group as DAG JSON.

        Returns:
            ``{"id": ...}``, with ``"parent"`` when nested.
        """
        result: dict[str, Any] = {"id": self.id}
        if self.parent is not None:
            result["parent"] = self.parent
        return result


@dataclass(frozen=True, slots=True)
class DagParams:
    """The run parameters a DAG takes (``Dag(params=...)``, decision 138).

    Attributes:
        type_desc: The declared class's type: a dataclass or a Pydantic model.
        schema: A JSON Schema of it, as JSON values (a date as ``format: date``).
        defaults: The fields' defaults, as JSON.
    """

    type_desc: TypeDesc
    schema: Mapping[str, Any]
    defaults: Mapping[str, Any] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        """The parameters as DAG JSON.

        Returns:
            ``{"type": ..., "schema": ..., "defaults": ...}`` (``defaults`` only if not empty).
        """
        result: dict[str, Any] = {"type": self.type_desc.to_json(), "schema": dict(self.schema)}
        if self.defaults:
            result["defaults"] = dict(self.defaults)
        return result


@dataclass(frozen=True, slots=True)
class Resource:
    """A resource: one thing of two parts, each a task of the DAG (decision 259).

    Attributes:
        setup: The task that creates it; its ID is the resource's.
        cleanup: The task that undoes it, once every user is done.
        users: The tasks that need it, in the order of the edges.
        blocking: Whether what follows its group waits for its cleanup (decision 266).
        unschedulable_timeout_ms: How long a user may wait for a worker before it fails
            (decision 273); ``None``: no limit.
    """

    setup: str
    cleanup: str
    users: Sequence[str] = ()
    blocking: bool = True
    unschedulable_timeout_ms: int | None = None

    def to_json(self) -> dict[str, Any]:
        """The resource as DAG JSON.

        Returns:
            ``{"setup": ..., "cleanup": ..., "users": [...]}``, with ``"blocking": false``
            and ``"unschedulable_timeout_ms"`` when set.
        """
        result: dict[str, Any] = {
            "setup": self.setup,
            "cleanup": self.cleanup,
            "users": list(self.users),
        }
        if not self.blocking:
            result["blocking"] = False
        if self.unschedulable_timeout_ms is not None:
            result["unschedulable_timeout_ms"] = self.unschedulable_timeout_ms
        return result


@dataclass(frozen=True, slots=True)
class Dag:
    """A DAG: its identity, trigger, tasks and dependencies.

    Attributes:
        id: The DAG's ID.
        location: Where it is defined.
        tasks: The tasks, in declaration order.
        edges: The dependencies between them.
        trigger: What starts its runs (besides people and other DAGs).
        initial_since: ``since`` of the run on the DAG's first fire time.
        max_active_runs: At most this many runs at a time; ``None`` for no limit.
        max_active_tasks: At most this many of its tasks running at once, across all its
            runs; ``None`` for no limit.
        description: Shown in the UI.
        tags: Shown in the UI and used for filtering.
        produced_by: The schedr version producing this JSON (the installed one by default).
        groups: The task groups, outer before inner.
        params: The run parameters it takes; ``None``: none.
        resources: Its resources.
        notify: The channels it notifies, and of which events.
        depots: The depots it reads, each with its one reader (decision 549).
        replies: The reply boxes of its ``Parcel`` nodes it reads, each with its one reader.
    """

    id: str
    location: DagLocation
    tasks: Sequence[Task] = ()
    edges: Sequence[Edge] = ()
    trigger: Trigger = field(default_factory=NoTrigger)
    initial_since: datetime | None = None
    max_active_runs: int | None = 1
    max_active_tasks: int | None = None
    description: str | None = None
    tags: Sequence[str] = ()
    produced_by: SchedrVersion = field(default_factory=SchedrVersion.current)
    groups: Sequence[Group] = ()
    params: DagParams | None = None
    resources: Sequence[Resource] = ()
    notify: Sequence[NotifyEntry] = ()
    depots: Sequence[DagDepot] = ()
    replies: Sequence[DagReplies] = ()

    def __post_init__(self) -> None:
        """Validates the DAG ID, unique task IDs, edges between known tasks and the limits.

        Raises:
            IdError: If the DAG ID is invalid, or two tasks have the same ID.
            ValueError: If an edge names an unknown task or ``max_active_runs`` isn't
                positive.
        """
        validate_dag_id(self.id)
        seen: set[str] = set()
        for task in self.tasks:
            if task.id in seen:
                raise IdError(f"task ID `{task.id}` is defined twice in DAG `{self.id}`")
            seen.add(task.id)
        for edge in self.edges:
            for end in (edge.from_, edge.to):
                if end not in seen:
                    raise ValueError(f"edge {edge.from_} -> {edge.to}: no task `{end}`")
        for resource in self.resources:
            for end in (resource.setup, resource.cleanup, *resource.users):
                if end not in seen:
                    raise ValueError(f"resource `{resource.setup}`: no task `{end}`")
        if self.max_active_runs is not None and self.max_active_runs <= 0:
            raise ValueError(f"max_active_runs must be positive, got {self.max_active_runs}")
        if self.max_active_tasks is not None and self.max_active_tasks <= 0:
            raise ValueError(f"max_active_tasks must be positive, got {self.max_active_tasks}")

    def to_json(self) -> dict[str, Any]:
        """The DAG as DAG JSON.

        Returns:
            The document the master stores; ``description`` and ``tags`` only when set.

        Raises:
            ValueError: If a timestamp is naive.
        """
        result: dict[str, Any] = {
            "produced_by": str(self.produced_by),
            "id": self.id,
            "location": self.location.to_json(),
        }
        if self.description is not None:
            result["description"] = self.description
        if self.tags:
            result["tags"] = list(self.tags)
        result |= {
            "trigger": self.trigger.to_json(),
            "initial_since": format_optional_timestamp(self.initial_since),
            "max_active_runs": self.max_active_runs,
            "tasks": [t.to_json() for t in self.tasks],
            "edges": [e.to_json() for e in self.edges],
        }
        if self.max_active_tasks is not None:
            result["max_active_tasks"] = self.max_active_tasks
        if self.groups:
            result["groups"] = [g.to_json() for g in self.groups]
        if self.params is not None:
            result["params"] = self.params.to_json()
        if self.resources:
            result["resources"] = [r.to_json() for r in self.resources]
        if self.notify:
            result["notify"] = [n.to_json() for n in self.notify]
        if self.depots:
            result["depots"] = [d.to_json() for d in self.depots]
        if self.replies:
            result["replies"] = [r.to_json() for r in self.replies]
        return result
