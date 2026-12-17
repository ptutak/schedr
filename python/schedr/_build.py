"""Internal machinery shared by ``Dag``, ``@task`` and the operators.

A ``with Dag(...)`` block pushes a :class:`DagBuilder`; tasks created inside it add nodes and
edges to it. Arguments are turned into DAG JSON values here, recording a data dependency for
every upstream output they reference.
"""

import dataclasses
import logging
import sys
import warnings
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import timedelta
from pathlib import Path
from types import FrameType
from typing import Any, Protocol

from schedr._build_services import (
    _LIBRARY_PATHS as _LIBRARY_PATHS,
)
from schedr._build_services import (
    _code_names as _code_names,
)
from schedr._build_services import (
    _library_code as _library_code,
)
from schedr._build_services import (
    _referred as _referred,
)
from schedr._build_services import (
    log_found as log_found,
)
from schedr._build_services import (
    service_uses as service_uses,
)
from schedr._build_services import (
    services_of as services_of,
)
from schedr._build_types import (
    _DAG_CTX_TYPES as _DAG_CTX_TYPES,
)
from schedr._build_types import (
    _RENDERABLE as _RENDERABLE,
)
from schedr._build_types import (
    _container_misfit as _container_misfit,
)
from schedr._build_types import (
    _dag_ctx_type as _dag_ctx_type,
)
from schedr._build_types import (
    _element_annotation as _element_annotation,
)
from schedr._build_types import (
    _element_type as _element_type,
)
from schedr._build_types import (
    _first_misfit as _first_misfit,
)
from schedr._build_types import (
    _is_date_like as _is_date_like,
)
from schedr._build_types import (
    _mapped_type as _mapped_type,
)
from schedr._build_types import (
    _misfit as _misfit,
)
from schedr._build_types import (
    _place_misfit as _place_misfit,
)
from schedr._build_types import (
    _record_keys as _record_keys,
)
from schedr._build_types import (
    _reference_misfit as _reference_misfit,
)
from schedr._build_types import (
    check_fits as check_fits,
)
from schedr._build_types import (
    check_literals as check_literals,
)
from schedr._build_types import (
    check_template_references as check_template_references,
)
from schedr._build_types import (
    is_renderable as is_renderable,
)
from schedr._build_types import (
    may_have_field as may_have_field,
)
from schedr._build_types import (
    params_type as params_type,
)
from schedr._build_types import (
    reference_label as reference_label,
)
from schedr._build_types import (
    reference_type as reference_type,
)
from schedr._build_types import (
    typed_references as typed_references,
)
from schedr._build_types import (
    typed_templates as typed_templates,
)
from schedr._build_values import (
    _check_key as _check_key,
)
from schedr._build_values import (
    _hides_tstring as _hides_tstring,
)
from schedr._build_values import (
    is_reference as is_reference,
)
from schedr._build_values import (
    note_upstream as note_upstream,
)
from schedr._build_values import (
    templates_in as templates_in,
)
from schedr._build_values import (
    to_template as to_template,
)
from schedr._build_values import (
    to_value as to_value,
)
from schedr._model import (
    CleanupScript,
    CommandLine,
    DagDepot,
    DagReplies,
    Edge,
    EdgeKind,
    Expand,
    FirstOfKind,
    IdError,
    OutcomeRef,
    OutputRef,
    ParcelKind,
    PythonKind,
    ReaderRef,
    Reference,
    Resource,
    ScalarType,
    SecretDecl,
    SensorKind,
    Task,
    TaskCleanup,
    TaskKind,
    TaskParcels,
    TaskSettings,
    TriggerDagKind,
    TypeDesc,
    WaitForEventKind,
    WaitForKind,
    WaitForParcelsKind,
    validate_task_id,
)
from schedr._serialization import (
    follow_path,
    is_assignable,
    type_name,
)
from schedr.outcomes import DEFAULT, TIMED_OUT_NAME, DagHint, OutcomeSpec, RunIf
from schedr_extension._typed import ServiceProxy

_log = logging.getLogger(__name__)

type Upstream = tuple[str, tuple[str, ...]]


class ReaderSource(Protocol):
    """A Parcels reader as a task's ``parcels=`` holds it (``schedr.parcels.ParcelReader``)."""

    @property
    def ref(self) -> ReaderRef:
        """Which reader, as DAG JSON names it."""
        ...

    @property
    def all(self) -> bool:
        """Whether it takes a list."""
        ...

    def use(self, builder: DagBuilder, used_by: str, step: str | None) -> None:
        """Records it as the DAG's reader of its depot or reply box."""
        ...


@dataclass(frozen=True, slots=True)
class ReaderUse:
    """A DAG's reader of a depot or a reply box, and what uses it (decision 549).

    Attributes:
        entry: The depot or reply box, with the reader.
        used_by: What uses it, for messages (``the trigger``, ``step `wait```).
        step: The step using it; ``None`` for the trigger.
    """

    entry: DagDepot | DagReplies
    used_by: str
    step: str | None


"""An upstream task a value references, with the outcomes its edge is taken on (``()``: any)."""


class HasReference(Protocol):
    """Something that stands for data known only at run time (an output, ``dag_ctx``)."""

    def _schedr_reference(self) -> Reference:
        """The reference in DAG JSON."""
        ...


@dataclass(frozen=True, slots=True)
class CleanupWanted:
    """What a task's cleanup runs and takes, before its settings are resolved.

    Attributes:
        line: The command it runs; ``None``: the task's ``cleanup=`` function.
        handles: The handle types it takes: ``None`` any, empty none.
        script: The script it runs (a declaration's ``[cleanup]``).
    """

    line: CommandLine | None = None
    handles: tuple[str, ...] | None = None
    script: CleanupScript | None = None
    extension: bool = False


@dataclass(frozen=True, slots=True)
class TaskOptions:
    """Settings given on a task or in ``StepDefaults``; ``None`` means "not set here".

    Attributes:
        retries: How many times a failed attempt is retried.
        retry_delay: The delay before each retry.
        timeout: The attempt's timeout.
        max_wait: How long a wait step waits.
        queue: The queue the task goes to.
        max_output_size: The output size limit in bytes.
        preload: A Python task forks from the preloaded fork server.
        fresh_process: A Python task is always a new process.
        run_if: Its trigger rule.
        max_active: At most this many instances running at once, across all runs.
        max_active_per_run: The same within one run.
        secrets: The secrets it declares (``secrets=``); a task's own, never inherited.
        connections: The connections it opens (``connections=``, decision 179), by name.
        memory: Its own memory budget in bytes (``memory=``, decision 436).
        hard_memory_limit: Also capped hard at ``memory`` (decision 438).
        parcels: The reader whose Parcels its first attempt takes (``parcels=``, decision
            549); a task's own, never inherited.
        parcels_param: The parameter ``parcels`` are handed to: its function's first.
    """

    retries: int | None = None
    retry_delay: timedelta | None = None
    timeout: timedelta | None = None
    queue: str | None = None
    max_output_size: int | None = None
    preload: bool | None = None
    fresh_process: bool | None = None
    run_if: RunIf | None = None
    max_active: int | None = None
    max_active_per_run: int | None = None
    secrets: tuple[SecretDecl, ...] | None = None
    connections: tuple[str, ...] | None = None
    cleanup_timeout: timedelta | None = None
    cleanup_retries: int | None = None
    cleanup_retry_delay: timedelta | None = None
    cleanup_anywhere: bool | None = None
    uses: tuple[object, ...] | None = None
    max_wait: timedelta | None = None
    memory: int | None = None
    hard_memory_limit: bool | None = None
    parcels: ReaderSource | None = None
    parcels_param: str | None = None

    def over(self, base: TaskOptions) -> TaskOptions:
        """These options, falling back to ``base`` where not set.

        Args:
            base: The options that apply where these don't set a value.

        Returns:
            The combined options.
        """
        return TaskOptions(
            retries=base.retries if self.retries is None else self.retries,
            retry_delay=base.retry_delay if self.retry_delay is None else self.retry_delay,
            timeout=base.timeout if self.timeout is None else self.timeout,
            max_wait=base.max_wait if self.max_wait is None else self.max_wait,
            queue=base.queue if self.queue is None else self.queue,
            max_output_size=(
                base.max_output_size if self.max_output_size is None else self.max_output_size
            ),
            preload=base.preload if self.preload is None else self.preload,
            fresh_process=base.fresh_process if self.fresh_process is None else self.fresh_process,
            run_if=base.run_if if self.run_if is None else self.run_if,
            max_active=base.max_active if self.max_active is None else self.max_active,
            max_active_per_run=(
                base.max_active_per_run
                if self.max_active_per_run is None
                else self.max_active_per_run
            ),
            secrets=base.secrets if self.secrets is None else self.secrets,
            connections=base.connections if self.connections is None else self.connections,
            cleanup_timeout=(
                base.cleanup_timeout if self.cleanup_timeout is None else self.cleanup_timeout
            ),
            cleanup_retries=(
                base.cleanup_retries if self.cleanup_retries is None else self.cleanup_retries
            ),
            cleanup_retry_delay=(
                base.cleanup_retry_delay
                if self.cleanup_retry_delay is None
                else self.cleanup_retry_delay
            ),
            cleanup_anywhere=(
                base.cleanup_anywhere if self.cleanup_anywhere is None else self.cleanup_anywhere
            ),
            uses=base.uses if self.uses is None else self.uses,
            memory=base.memory if self.memory is None else self.memory,
            hard_memory_limit=(
                base.hard_memory_limit if self.hard_memory_limit is None else self.hard_memory_limit
            ),
            # A task's own, never inherited (decision 549).
            parcels=self.parcels,
            parcels_param=self.parcels_param,
        )

    def cleanup_set(self) -> str | None:
        """The first ``cleanup_*`` option set, which only a task with a cleanup can have.

        Returns:
            Its name, or ``None``.
        """
        for name in (
            "cleanup_timeout",
            "cleanup_retries",
            "cleanup_retry_delay",
            "cleanup_anywhere",
        ):
            if getattr(self, name) is not None:
                return name
        return None

    def cleanup(self, wanted: CleanupWanted) -> TaskCleanup:
        """A task's cleanup, with the built-in defaults where nothing is set.

        Args:
            wanted: What it runs and takes.

        Returns:
            The cleanup in DAG JSON.

        Raises:
            ValueError: If a duration isn't a whole number of milliseconds or is out of range,
                or the retries are negative.
        """
        defaults = TaskCleanup()
        retries = defaults.retries if self.cleanup_retries is None else self.cleanup_retries
        if retries < 0:
            raise ValueError(f"cleanup_retries must not be negative, got {retries}")
        return TaskCleanup(
            wanted.line,
            None
            if self.cleanup_timeout is None
            else to_ms(self.cleanup_timeout, "cleanup_timeout"),
            retries,
            (
                defaults.retry_delay_ms
                if self.cleanup_retry_delay is None
                else to_ms(self.cleanup_retry_delay, "cleanup_retry_delay")
            ),
            wanted.handles,
            bool(self.cleanup_anywhere),
            wanted.script,
            wanted.extension,
        )

    def settings(self) -> TaskSettings:
        """The resolved settings, with the built-in defaults where nothing is set.

        Returns:
            The task's settings in DAG JSON.

        Raises:
            ValueError: If a duration isn't a whole number of milliseconds or is out of range.
        """
        defaults = TaskSettings()
        return TaskSettings(
            retries=defaults.retries if self.retries is None else self.retries,
            retry_delay_ms=(
                defaults.retry_delay_ms
                if self.retry_delay is None
                else to_ms(self.retry_delay, "retry_delay")
            ),
            timeout_ms=None if self.timeout is None else to_ms(self.timeout, "timeout"),
            queue=defaults.queue if self.queue is None else self.queue,
            max_output_size=(
                defaults.max_output_size if self.max_output_size is None else self.max_output_size
            ),
            preload=defaults.preload if self.preload is None else self.preload,
            fresh_process=(
                defaults.fresh_process if self.fresh_process is None else self.fresh_process
            ),
            run_if=defaults.run_if if self.run_if is None else self.run_if.value,
            max_active=self.max_active,
            max_active_per_run=self.max_active_per_run,
            memory_bytes=self.memory,
            hard_memory_limit=bool(self.hard_memory_limit),
        )


"""Where the standard library and installed packages are: code a DAG's proxies aren't in."""


_SIZE_UNITS = {"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30}


def memory_size(value: int | str | None, where: str) -> int | None:
    """A ``memory=`` value in bytes.

    Bytes (``2 * GiB``) or a size as the configuration writes one (``"2GiB"``, ``"512MiB"``,
    ``"1024KiB"``, ``"20000000B"``).

    Args:
        value: The value given; ``None`` when not set.
        where: Where it was given, for the message.

    Returns:
        The bytes, or ``None``.

    Raises:
        TypeError: For a value that is neither.
        ValueError: For a string that isn't a size.
    """
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | str):
        raise TypeError(
            f'{where}: memory= takes bytes or a size such as "2GiB", got {type(value).__name__}'
        )
    if isinstance(value, int):
        return value
    digits = len(value) - len(value.lstrip("0123456789"))
    unit = _SIZE_UNITS.get(value[digits:])
    if digits == 0 or unit is None:
        raise ValueError(
            f"{where}: memory={value!r} isn't a size: a number and B, KiB, MiB or GiB, "
            'such as "2GiB"'
        )
    return int(value[:digits]) * unit


def hint_unmapped_per_run(options: TaskOptions, task_id: str, stacklevel: int) -> None:
    """Warns that ``max_active_per_run`` set on an unmapped task limits nothing (decision 90A).

    Only for a value the task sets itself: one from ``StepDefaults`` is meant for the DAG's
    mapped tasks.

    Args:
        options: The task's own options.
        task_id: The task, for the message.
        stacklevel: How far up the DAG file's line is, from this function's caller.
    """
    if options.max_active_per_run is not None:
        warnings.warn(
            DagHint(
                f"task `{task_id}`: `max_active_per_run` limits nothing on a task that isn't "
                "mapped (it has one instance a run); `max_active` limits it across runs"
            ),
            stacklevel=stacklevel + 1,
        )


def to_ms(duration: timedelta, name: str) -> int:
    """A duration in whole milliseconds.

    Args:
        duration: The duration.
        name: The argument's name, for messages.

    Returns:
        The duration in milliseconds.

    Raises:
        TypeError: If it isn't a ``timedelta``.
        ValueError: If it is negative or has a fraction of a millisecond.
    """
    if not isinstance(duration, timedelta):
        raise TypeError(f"{name} must be a timedelta, got {type(duration).__name__}")
    micros = (duration.days * 86_400 + duration.seconds) * 1_000_000 + duration.microseconds
    if micros < 0:
        raise ValueError(f"{name} must not be negative, got {duration}")
    if micros % 1000:
        raise ValueError(f"{name} must be a whole number of milliseconds, got {duration}")
    return micros // 1000


@dataclass
class GroupScope:
    """A task group being defined, or defined (``with group(...)``; decision 56A).

    Attributes:
        id: Its ID: its name, prefixed by its parents' (``load.eu``).
        parent: The group it is nested in.
        options: The options its tasks get unless they set their own (its parents' under
            its own).
        members: The tasks in it, nested groups' included, in definition order.
        dag: The DAG it belongs to (a group used in another is refused, B125).
    """

    id: str
    parent: str | None
    options: TaskOptions
    members: list[str] = field(default_factory=list)
    dag: DagBuilder | None = field(default=None, compare=False, repr=False)


class DeclaredResource(Protocol):
    """A resource as declared, its two parts settled when the DAG is complete."""

    @property
    def blocking(self) -> bool:
        """Whether what follows the resource's group waits for its cleanup."""
        ...

    @property
    def unschedulable_timeout(self) -> timedelta | None:
        """How long a user may wait for a worker before it fails."""
        ...

    def finish(self, builder: DagBuilder, setup: str) -> str:
        """Adds its cleanup to the DAG.

        Args:
            builder: The DAG.
            setup: Its setup task.

        Returns:
            The cleanup task's ID.
        """
        ...


def _leads_to(following: Mapping[str, set[str]], start: str, goal: str) -> bool:
    """Whether a path of ``following`` goes from a task to another, or it is that task."""
    seen = {start}
    waiting = [start]
    while waiting:
        at = waiting.pop()
        if at == goal:
            return True
        fresh = following.get(at, set()) - seen
        seen |= fresh
        waiting.extend(fresh)
    return False


class DagBuilder:
    """The tasks and edges of the DAG being defined."""

    def __init__(self, dag_id: str, defaults: TaskOptions) -> None:
        """Starts an empty DAG.

        Args:
            dag_id: The DAG's ID, for messages.
            defaults: The DAG's task defaults.
        """
        self.dag_id = dag_id
        self.defaults = defaults
        self.tasks: dict[str, Task] = {}
        self.edges: list[Edge] = []
        self.functions: dict[str, Callable[..., Any]] = {}
        # The type of its events' data, with an event trigger.
        self.event_data: TypeDesc | None = None
        self.cleanups: dict[str, Callable[..., Any]] = {}
        # Resources by their setup task, and what each task's `uses=` names: both settled once
        # the DAG is complete, for a cleanup or a setup may come after its users.
        self.resources: dict[str, DeclaredResource] = {}
        self.uses: dict[str, tuple[object, ...]] = {}
        # The service proxies named in a task's `uses=` (decision 537).
        self.named_services: dict[str, tuple[ServiceProxy, ...]] = {}
        self.outcomes: dict[str, OutcomeSpec] = {}
        self.outcome_types: dict[str, dict[str, TypeDesc]] = {}
        # Arguments that take a reference, checked once the DAG is complete (check_nones).
        self.none_checks: list[tuple[str, str, OutputRef | OutcomeRef, TypeDesc]] = []
        # Mapped tasks (`.expand()`): their output is the list of their instances' outputs.
        self.mapped: set[str] = set()
        # Task groups, outer before inner, and the ones open now (innermost last).
        self.groups: dict[str, GroupScope] = {}
        self.open_groups: list[GroupScope] = []
        # Dependencies on groups, made once the DAG is complete (`make_group_dependencies`),
        # each with where it was written (`file:line`, for its errors).
        self.group_dependencies: list[tuple[object, object, str, str]] = []
        # Who follows a group, for the cleanups in it to hold (`wait_for_cleanups`).
        self.after_groups: list[tuple[GroupScope, str]] = []
        # The run parameters it takes (`Dag(params=...)`): their class and type, for
        # `dag_ctx.params` references.
        self.params_class: type | None = None
        self.params_type: TypeDesc | None = None
        # The Parcels' readers it uses (decision 549), by depot or by `Parcel` node: each with
        # what uses it and the step that use is (`None` for the trigger), one each (decision
        # note 104).
        self.readers: dict[tuple[str, str], ReaderUse] = {}

    def use_reader(self, key: tuple[str, str], use: ReaderUse) -> None:
        """Records the DAG's reader of a depot or a reply box, and what uses it.

        Args:
            key: ``("depot", name)`` or ``("replies", parcel task)``.
            use: The reader and what uses it.

        Raises:
            ValueError: For a second reader of it in this DAG (decision note 104), naming both.
        """
        earlier = self.readers.get(key)
        if earlier is not None:
            what = f"depot `{key[1]}`" if key[0] == "depot" else f"the replies of `{key[1]}`"
            raise ValueError(
                f"DAG `{self.dag_id}` reads {what} twice: by {earlier.used_by} and by "
                f"{use.used_by}; a DAG reads it through one reader: use one, or a list "
                "(`all=True`) where one takes several"
            )
        self.readers[key] = use

    def check_settled_by(self) -> None:
        """Checks each reader's ``settled_by`` comes after what uses it (decision note 103).

        Raises:
            ValueError: For a step that isn't one of the DAG's, or doesn't come after the
                reader's use in the graph.
        """
        downstream: dict[str, list[str]] = {t: [] for t in self.tasks}
        for edge in self.edges:
            downstream.setdefault(edge.from_, []).append(edge.to)
        for use in self.readers.values():
            settled_by = use.entry.reader.settled_by
            if settled_by is None:
                continue
            if settled_by not in self.tasks:
                raise ValueError(
                    f"DAG `{self.dag_id}`: {use.used_by}'s `settled_by` names `{settled_by}`, "
                    "which isn't one of its steps"
                )
            if use.step is None:
                # The trigger's Parcels come before every step.
                continue
            seen = {use.step}
            pending = [use.step]
            while pending:
                for nxt in downstream.get(pending.pop(), []):
                    if nxt not in seen:
                        seen.add(nxt)
                        pending.append(nxt)
            if settled_by == use.step or settled_by not in seen:
                raise ValueError(
                    f"DAG `{self.dag_id}`: {use.used_by}'s `settled_by={settled_by}` doesn't "
                    f"come after `{use.step}` in the graph: the step settling its Parcels runs "
                    "once they are taken"
                )

    def parcel_entries(self) -> tuple[list[DagDepot], list[DagReplies]]:
        """The depots and reply boxes the DAG reads, each with its reader.

        Returns:
            The depots, then the reply boxes, in the order first used.
        """
        depots = [u.entry for u in self.readers.values() if isinstance(u.entry, DagDepot)]
        replies = [u.entry for u in self.readers.values() if isinstance(u.entry, DagReplies)]
        return depots, replies

    def qualified(self, task_id: str) -> str:
        """A task's ID inside the open groups: their prefix, then ``task_id``.

        Args:
            task_id: The task's own ID.

        Returns:
            E.g. ``load.eu.extract`` inside ``with group("load"): with group("eu"):``.
        """
        return f"{self.open_groups[-1].id}.{task_id}" if self.open_groups else task_id

    def open_group(self, name: str, options: TaskOptions) -> GroupScope:
        """Starts a group inside the open ones.

        Args:
            name: Its own name (one ID segment).
            options: Its own options (``defaults=`` with ``run_if=`` over them).

        Returns:
            The group, open.

        Raises:
            IdError: For an invalid name, one used twice in a parent, or one that is a task's
                ID.
        """
        if not isinstance(name, str) or "." in name:
            raise IdError(f"group name {name!r} must be one ID part, without `.`")
        group_id = self.qualified(name)
        validate_task_id(group_id)
        if group_id in self.groups:
            raise IdError(f"group `{group_id}` is defined twice in DAG `{self.dag_id}`")
        if group_id in self.tasks:
            raise IdError(f"group `{group_id}` has the ID of a task of DAG `{self.dag_id}`")
        parent = self.open_groups[-1] if self.open_groups else None
        inherited = parent.options if parent is not None else TaskOptions()
        scope = GroupScope(
            group_id, parent.id if parent else None, options.over(inherited), dag=self
        )
        self.groups[group_id] = scope
        self.open_groups.append(scope)
        return scope

    def close_group(self, scope: GroupScope) -> None:
        """Ends a group's block, and those of the groups opened in it and left open.

        A block whose error was caught in the DAG file ends too: tasks created from here on
        aren't theirs.

        Args:
            scope: The group.
        """
        while scope in self.open_groups:
            self.open_groups.pop()

    def ends(self, scope: GroupScope, *, upstream: bool) -> list[str]:
        """A group's last tasks (``upstream``) or first tasks, from the DAG's edges now.

        Args:
            scope: The group.
            upstream: Its last tasks (none of its tasks after them) or its first ones.

        Returns:
            Their IDs, in definition order.

        Raises:
            ValueError: For a group whose tasks form a cycle (so none is first or last).
        """
        members = set(scope.members)
        inside = [e for e in self.edges if e.from_ in members and e.to in members]
        if upstream:
            found = [t for t in scope.members if not any(e.from_ == t for e in inside)]
        else:
            found = [t for t in scope.members if not any(e.to == t for e in inside)]
        if not found and members:
            cycle = self.find_cycle(within=members) or []
            raise ValueError(
                f"group `{scope.id}`'s tasks form a cycle: {' -> '.join(cycle)}, so none is "
                f"its {'last' if upstream else 'first'}"
            )
        return found

    def make_group_dependencies(self) -> None:
        """Makes the dependencies on groups (decision 56A), once every edge is known.

        A group stands for its last tasks upstream and its first tasks downstream, as the
        whole DAG's edges make them, wherever those edges were written. So a dependency that
        may add an edge inside a group is made before any that reads that group's ends,
        whatever the order they were written in (written order otherwise). The edges from a
        group's last tasks are plain order edges, a ``@branch``'s too (decision 94).

        Raises:
            ValueError: For a dependency on a group without tasks, one making a task depend on
                itself, or dependencies that each need the other's edges first.
        """
        written = list(self.group_dependencies)
        self.group_dependencies = []
        reads = [_groups_in(up) | _groups_in(down) for up, down, _, _ in written]
        # The groups a dependency may add an edge inside: one holding a task it may start
        # from and one it may go to (a group operand may stand for any of its tasks).
        writes = []
        for up, down, _, _ in written:
            starts, finishes = set(task_ids_in(up)), set(task_ids_in(down))
            writes.append(
                {
                    g.id
                    for g in self.groups.values()
                    if starts & set(g.members) and finishes & set(g.members)
                }
            )
        before = {
            n: {m for m in range(len(written)) if m != n and writes[m] & reads[n]}
            for n in range(len(written))
        }
        done: list[int] = []
        while len(done) < len(written):
            ready = [n for n in range(len(written)) if n not in done and before[n] <= set(done)]
            if not ready:
                stuck = [
                    f"`{written[n][2]}` at {written[n][3]}"
                    for n in range(len(written))
                    if n not in done
                ]
                raise ValueError(
                    "dependencies on groups each need the other's edges first "
                    f"({', '.join(stuck)}): write the tasks' own dependencies instead"
                )
            done.append(ready[0])
        for n in done:
            upstream, downstream, what, where = written[n]
            try:
                self._make_group_dependency(upstream, downstream, what)
            except ValueError as e:
                # Made after the line that wrote it: the message says where that was.
                raise ValueError(f"{where}: {e}") from None

    def _make_group_dependency(self, upstream: object, downstream: object, what: str) -> None:
        ups: Sequence[object] = upstream if isinstance(upstream, list | tuple) else [upstream]
        downs = task_ids_of(downstream, what, upstream=False)
        for item in ups:
            on = tuple(getattr(item, "_schedr_on", ()))
            scope = getattr(item, "_schedr_group", None)
            group_end = isinstance(scope, GroupScope)
            if isinstance(scope, GroupScope):
                self.after_groups.extend((scope, down) for down in downs)
            for up in task_ids_of(item, what):
                for down in downs:
                    self.add_edge(up, down, EdgeKind.ORDER, on, plain=group_end)

    def add_task(
        self,
        task_id: str,
        kind: TaskKind,
        output_type: TypeDesc,
        options: TaskOptions,
        outcomes: OutcomeSpec = DEFAULT,
        outcome_types: Mapping[str, TypeDesc] | None = None,
        expand: Expand | None = None,
        cleanup: CleanupWanted | None = None,
    ) -> None:
        """Adds a task with its settings resolved against its groups' and the DAG's defaults.

        Args:
            task_id: The task's ID, qualified by its groups (see ``qualified``).
            kind: Its kind.
            output_type: The type of its output.
            options: Its own options.
            outcomes: Its outcomes.
            outcome_types: For an outcome union, each outcome's type (what ``.on()`` narrows
                to).
            expand: What a mapped task's instances vary over (``.expand()``).
            cleanup: What runs after each of its attempts (``cleanup=``), if anything.

        Raises:
            IdError: If a task with this ID already exists, or the ID is invalid.
            TypeError: For a ``cleanup_*`` option of its own without a cleanup.
        """
        validate_task_id(task_id)
        unused = options.cleanup_set()
        if cleanup is None and unused is not None:
            raise TypeError(f"task `{task_id}`: `{unused}` without `cleanup=`")
        if task_id in self.tasks:
            raise IdError(
                f"task ID `{task_id}` is defined twice in DAG `{self.dag_id}`; give one a "
                "different ID (`task_id=` for operators, `.override(task_id=...)` for @task)"
            )
        if task_id in self.groups:
            raise IdError(f"task ID `{task_id}` is a group's ID in DAG `{self.dag_id}`")
        scope = self.open_groups[-1] if self.open_groups else None
        if scope is not None:
            options = options.over(scope.options)
            for group in self.open_groups:
                group.members.append(task_id)
        resolved = options.over(self.defaults)
        if resolved.uses:
            # A service proxy in `uses=` is a service it calls (decision 537), the rest resources.
            resources = tuple(u for u in resolved.uses if not isinstance(u, ServiceProxy))
            if resources:
                self.uses[task_id] = resources
            services = tuple(u for u in resolved.uses if isinstance(u, ServiceProxy))
            if services:
                self.named_services[task_id] = services
        settings = resolved.settings()
        if isinstance(
            kind,
            SensorKind
            | WaitForKind
            | WaitForEventKind
            | WaitForParcelsKind
            | ParcelKind
            | TriggerDagKind,
        ):
            # `timeout` is a limit on a task's work; it waits `max_wait`, then ends `TimedOut`.
            settings = replace(settings, timeout_ms=None)
            waits = _wait_ms(resolved.max_wait, task_id)
            if waits is not None:
                kind = replace(kind, max_wait_ms=waits)
        self.tasks[task_id] = Task(
            task_id,
            kind,
            output_type,
            settings,
            outcomes.declared(),
            group=scope.id if scope is not None else None,
            expand=expand,
            secrets=options.secrets or (),
            connections=options.connections or (),
            cleanup=None if cleanup is None else resolved.cleanup(cleanup),
            parcels=(
                None
                if options.parcels is None
                else TaskParcels(
                    options.parcels.ref,
                    options.parcels_param or "",
                    _wait_ms(resolved.max_wait, task_id),
                )
            ),
        )
        if expand is not None:
            self.mapped.add(task_id)
        self.outcomes[task_id] = outcomes
        self.outcome_types[task_id] = dict(outcome_types or {})

    def refuse_second_setup(self, setup: str, declared: DeclaredResource) -> None:
        """Refuses a resource already set up in the DAG (decision 223).

        Args:
            setup: The setup task about to be added.
            declared: The resource.

        Raises:
            TypeError: For a resource set up twice in the DAG.
        """
        for task_id, known in self.resources.items():
            if known is declared:
                raise TypeError(
                    f"resource `{task_id}`: a setup runs once in a DAG, and this one is called "
                    f"again as `{setup}`"
                )

    def add_resource(self, setup: str, declared: DeclaredResource) -> None:
        """Records a resource whose setup is in the DAG, for its cleanup and users at the end.

        Args:
            setup: Its setup task.
            declared: The resource.
        """
        self.resources[setup] = declared

    def resource_setup(self, used: object, where: str) -> str:
        """The setup task of what ``uses=`` names.

        Args:
            used: A resource, or the output of its setup.
            where: The user, for the message.

        Returns:
            Its setup's ID.

        Raises:
            TypeError: For anything else, or a resource not set up in this DAG.
        """
        for task_id, known in self.resources.items():
            if known is getattr(used, "_schedr_resource", None):
                return task_id
        output_of: object = getattr(used, "_schedr_task_id", None)
        if isinstance(output_of, str) and output_of in self.resources:
            return output_of
        name = getattr(used, "__name__", None) or repr(used)
        if hasattr(used, "_schedr_resource"):
            raise TypeError(f"{where}: `uses=`: resource `{name}` isn't set up in this DAG")
        raise TypeError(f"{where}: `uses=` takes resources, got {name}")

    def finish_services(self) -> None:
        """Records the services each Python task calls (decision 536).

        Those its function and its cleanup's refer to, found and logged, and those its ``uses=``
        names; one seen twice is called at the versions both allow. Every function a task runs:
        a resource's cleanup is a task by now, a task's own cleanup runs with its task.

        Raises:
            TypeError: For a service it uses at no version in common.
        """
        for task_id, task in list(self.tasks.items()):
            runs = [self.functions.get(task_id), self.cleanups.get(task_id)]
            found = [proxy for fn in runs if fn is not None for proxy in services_of(fn)]
            log_found(f"task `{task_id}` of DAG `{self.dag_id}`", found)
            used = [*found, *self.named_services.get(task_id, ())]
            if not used:
                continue
            services = service_uses(used, f"task `{task_id}`")
            settings = replace(task.settings, services=services)
            self.tasks[task_id] = replace(task, settings=settings)

    def finish_resources(self) -> list[Resource]:
        """Adds each resource's cleanup and the requirement edges to its users.

        Returns:
            The resources in DAG JSON.

        Raises:
            TypeError: For what ``uses=`` can't name, or a cleanup that doesn't fit its resource.
        """
        for task_id, uses in self.uses.items():
            for used in uses:
                setup = self.resource_setup(used, f"task `{task_id}`")
                if setup != task_id:
                    self.add_edge(setup, task_id, EdgeKind.REQUIREMENT, plain=True)
        finished = []
        for setup, declared in self.resources.items():
            cleanup = declared.finish(self, setup)
            # Shown in its setup's group, but no member: the group's ends stay its work, and
            # `wait_for_cleanups` adds who follows the group (decision 266).
            self.tasks[cleanup] = dataclasses.replace(
                self.tasks[cleanup], group=self.tasks[setup].group
            )
            users = [
                edge.to
                for edge in self.edges
                if edge.from_ == setup
                and edge.to != cleanup
                and edge.kind in (EdgeKind.DATA, EdgeKind.REQUIREMENT)
            ]
            users = list(dict.fromkeys(users))
            if not users:
                warnings.warn(
                    DagHint(f"resource `{setup}` has no users: its cleanup runs right after it"),
                    stacklevel=4,
                )
            finished.append(
                Resource(
                    setup,
                    cleanup,
                    tuple(users),
                    blocking=declared.blocking,
                    unschedulable_timeout_ms=(
                        None
                        if declared.unschedulable_timeout is None
                        else to_ms(
                            declared.unschedulable_timeout,
                            f"resource `{setup}`: `unschedulable_timeout`",
                        )
                    ),
                )
            )
        return finished

    def wait_for_cleanups(self, resources: Sequence[Resource]) -> None:
        """Makes what follows a group wait for the cleanups in it (decision 266).

        Not a cleanup marked ``blocking=False``, nor one that would then wait for itself: a
        task that uses the resource, or comes before one that does, needs it still there.

        Args:
            resources: The DAG's resources, with their users.
        """
        following: dict[str, set[str]] = {}
        for edge in self.edges:
            following.setdefault(edge.from_, set()).add(edge.to)
        for resource in resources:
            for user in resource.users:
                following.setdefault(user, set()).add(resource.cleanup)
        for scope, task_id in self.after_groups:
            for resource in resources:
                if (
                    resource.setup in scope.members
                    and self.resources[resource.setup].blocking
                    and not _leads_to(following, task_id, resource.cleanup)
                ):
                    self.add_edge(resource.cleanup, task_id, EdgeKind.ORDER, plain=True)
                    following.setdefault(resource.cleanup, set()).add(task_id)

    def add_edge(
        self, from_: str, to: str, kind: EdgeKind, on: tuple[str, ...] = (), *, plain: bool = False
    ) -> None:
        """Adds a dependency, once for each outcome condition.

        Args:
            from_: The upstream task's ID.
            to: The downstream task's ID.
            kind: Why the dependency exists.
            on: The upstream outcomes it is taken on; empty for any.
            plain: Kept as ``kind`` even from a ``@branch`` (made by a dependency on a group
                that ends with it, decision 94).

        Raises:
            ValueError: For a task depending on itself or on a task of another DAG.
        """
        for end in (from_, to):
            if end not in self.tasks:
                raise ValueError(f"task `{end}` is not part of DAG `{self.dag_id}`")
        if from_ == to:
            raise ValueError(f"task `{to}` can't depend on itself")
        if kind is EdgeKind.ORDER and isinstance(self.tasks[to].kind, FirstOfKind):
            raise TypeError(
                f"`{from_}` can't be ordered before `{to}`: what it waits for are the tasks it was "
                "given, so order those, and keep it out of a group something is ordered before"
            )
        task = self.tasks[from_]
        if isinstance(task.kind, PythonKind) and task.kind.branch and not plain:
            # Every edge out of a branch is taken only when it chose its target.
            kind = EdgeKind.SELECTION
        names = self.outcomes[from_].names if from_ in self.outcomes else ()
        if kind == EdgeKind.ORDER and not on and TIMED_OUT_NAME in names:
            # A plain `>>` from a wait step means "when it has its value" (decision 324); from a
            # `Parcel` node, not once it was refused, as grey an end (decision 557).
            unmet = (
                {TIMED_OUT_NAME, "Refused"}
                if isinstance(task.kind, ParcelKind)
                else {TIMED_OUT_NAME}
            )
            on = tuple(name for name in names if name not in unmet)
        edge = Edge(from_, to, kind, on)
        if edge not in self.edges:
            self.edges.append(edge)

    def narrows(self, task_id: str, on: Sequence[str]) -> bool:
        """Whether ``.on(...)`` with the outcomes ``on`` leaves out some outcome of a task.

        Naming every outcome (``.on(Rows, Missing)`` for ``Rows | Missing``) is taken whatever
        the task ends with, like no condition at all.

        Args:
            task_id: The upstream task.
            on: The outcomes named; empty for no condition.

        Returns:
            True when an outcome it may end with isn't named.
        """
        if not on:
            return False
        spec = self.outcomes.get(task_id)
        return spec is None or not set(spec.names) <= set(on)

    def may_skip(self) -> set[str]:
        """The tasks that may be skipped, by their own rule over edges that may not be taken.

        An edge may not be taken when it has a condition (an outcome, a branch's choice) or its
        upstream task may be skipped. Under ``RunIf.NONE_FAILED`` a task is skipped only when
        every edge is, under ``RunIf.ALL_SUCCEEDED`` when any one is.

        Returns:
            Their IDs.
        """
        skippable: set[str] = set()
        changed = True
        while changed:
            changed = False
            for task_id, task in self.tasks.items():
                incoming = [e for e in self.edges if e.to == task_id]
                if task_id in skippable or not incoming:
                    continue
                # A requirement never lets a task run: it can only stop it, whatever the rule.
                enabling = [e for e in incoming if e.kind != EdgeKind.REQUIREMENT]
                stopped = any(
                    e.kind == EdgeKind.REQUIREMENT and e.from_ in skippable for e in incoming
                )
                not_taken = [
                    self.narrows(e.from_, e.on)
                    or e.kind == EdgeKind.SELECTION
                    or e.from_ in skippable
                    for e in enabling
                ]
                every = task.settings.run_if == RunIf.NONE_FAILED
                if stopped or (enabling and (all(not_taken) if every else any(not_taken))):
                    skippable.add(task_id)
                    changed = True
        return skippable

    def check_nones(self) -> None:
        """Checks, once the DAG is complete, that every parameter that may get ``None`` allows it.

        Under ``RunIf.NONE_FAILED`` a reference whose edge isn't taken (narrowed with
        ``.on()`` to an outcome that didn't happen, or to a task that was skipped) passes
        ``None``, as does an outcome reference to a task that was skipped, at any depth of an
        argument; that happens only when the task runs anyway, through another edge (a
        different upstream task or condition). A task with no such edge is skipped instead.

        Raises:
            TypeError: For a parameter that may get ``None`` and doesn't allow it.
        """
        skippable = self.may_skip()
        partial = self.instances_may_skip()
        for task_id, where, reference, expected in self.none_checks:
            if task_id not in self.tasks:
                continue  # Its definition failed (the error was caught in the DAG block).
            if isinstance(reference, OutputRef) and reference.task in partial:
                _check_mapped_none(reference, expected, where)
            if self.tasks[task_id].settings.run_if != RunIf.NONE_FAILED:
                continue
            on = tuple(reference.on) if isinstance(reference, OutputRef) else ()
            if not (self.narrows(reference.task, on) or reference.task in skippable):
                continue
            # A skipped setup stops its user: the value is there whenever the task runs.
            if not self.narrows(reference.task, on) and any(
                e.from_ == reference.task and e.to == task_id and e.kind == EdgeKind.REQUIREMENT
                for e in self.edges
            ):
                continue
            own = (reference.task, on)
            if not any(
                e.to == task_id and (e.from_, e.on) != own and e.kind != EdgeKind.REQUIREMENT
                for e in self.edges
            ):
                continue
            if not is_assignable(ScalarType("none"), expected):
                raise TypeError(
                    f"{where}: `{reference_label(reference)}` is None when its edge isn't "
                    f"taken and the task runs through another; allow None "
                    f"(`{type_name(expected)} | None`), or give the task "
                    "run_if=RunIf.ALL_SUCCEEDED (skipped instead)"
                )

    def instances_may_skip(self) -> set[str]:
        """The mapped tasks some of whose instances may be skipped while others run.

        An instance is skipped when its element's edge isn't taken: it maps element by element
        over a narrowed mapped output (``.expand(r=results.on(Rows))``), or over a mapped task
        whose instances may be skipped. Only under ``RunIf.NONE_FAILED``: under
        ``ALL_SUCCEEDED`` a skipped instance skips the whole task (B116), so its gathered list
        never holds ``None``.

        Returns:
            Their IDs.
        """
        found: set[str] = set()
        changed = True
        while changed:
            changed = False
            for task_id in self.mapped - found:
                if self.tasks[task_id].settings.run_if != RunIf.NONE_FAILED:
                    continue
                expand = self.tasks[task_id].expand
                assert expand is not None
                for reference in expand.references():
                    if not isinstance(reference, OutputRef) or reference.task not in self.mapped:
                        continue
                    if self.narrows(reference.task, reference.on) or reference.task in found:
                        found.add(task_id)
                        changed = True
                        break
        return found

    def find_cycle(self, within: set[str] | None = None) -> list[str] | None:
        """A dependency cycle, if there is one.

        Args:
            within: Only among these tasks (a group's), not the whole DAG.

        Returns:
            The task IDs around a cycle (first repeated at the end), or ``None``.
        """
        tasks = [t for t in self.tasks if within is None or t in within]
        downstream: dict[str, list[str]] = {t: [] for t in tasks}
        for edge in self.edges:
            if edge.from_ in downstream and edge.to in downstream:
                downstream[edge.from_].append(edge.to)
        # Depth first with a stack of its own: a long chain mustn't hit Python's recursion
        # limit (B115). 1: on the current path, 2: done.
        state: dict[str, int] = {}
        for start in tasks:
            if start in state:
                continue
            state[start] = 1
            path = [start]
            pending = [iter(downstream[start])]
            while pending:
                nxt = next(pending[-1], None)
                if nxt is None:
                    state[path.pop()] = 2
                    pending.pop()
                elif state.get(nxt) == 1:
                    return [*path[path.index(nxt) :], nxt]
                elif nxt not in state:
                    state[nxt] = 1
                    path.append(nxt)
                    pending.append(iter(downstream[nxt]))
        return None


_ACTIVE: list[DagBuilder] = []


def push(builder: DagBuilder) -> None:
    """Makes ``builder`` the DAG being defined.

    Args:
        builder: The new DAG's builder.

    Raises:
        RuntimeError: If another DAG is being defined (DAGs can't be nested).
    """
    if _ACTIVE:
        raise RuntimeError(
            f"`with Dag({builder.dag_id!r})` inside `with Dag({_ACTIVE[-1].dag_id!r})`: "
            "DAGs can't be nested"
        )
    _ACTIVE.append(builder)


def pop() -> None:
    """Ends the DAG being defined."""
    _ACTIVE.pop()


def active() -> DagBuilder | None:
    """The DAG being defined, if any.

    Returns:
        Its builder, or ``None`` outside ``with Dag(...)``.
    """
    return _ACTIVE[-1] if _ACTIVE else None


def check_same_dag(owner: DagBuilder | None, task_id: str, kind: str = "task") -> None:
    """Refuses a task's handle, or a group, from one DAG used while defining another (B107).

    Task IDs are per DAG: taken by ID alone, it would stand for this DAG's task of that name.

    Args:
        owner: The DAG the handle's task (or the group) belongs to.
        task_id: The task (or the group).
        kind: ``task`` or ``group``, for the message.

    Raises:
        ValueError: If another DAG is being defined.
    """
    builder = active()
    if owner is not None and builder is not None and owner is not builder:
        raise ValueError(
            f"{kind} `{task_id}` belongs to DAG `{owner.dag_id}`, not `{builder.dag_id}`: a "
            "task, output or group of one DAG can't be used in another (define it again in "
            "this DAG)"
        )


def require_active(what: str) -> DagBuilder:
    """The DAG being defined.

    Args:
        what: What is being created, for the message.

    Returns:
        Its builder.

    Raises:
        RuntimeError: Outside ``with Dag(...)``.
    """
    builder = active()
    if builder is None:
        raise RuntimeError(f"{what} must be created inside `with Dag(...)`")
    return builder


def task_ids_of(operand: object, what: str, *, upstream: bool = True) -> list[str]:
    """The task IDs a ``>>`` operand stands for.

    Args:
        operand: A task, an output (its task), a group, or a list of them.
        what: The operator, for messages.
        upstream: Which side the operand is on: a group stands for its leaves upstream and
            its roots downstream (decision 56A).

    Returns:
        The task IDs.

    Raises:
        TypeError: For anything else.
        ValueError: For a group without tasks.
    """
    items: Sequence[object] = operand if isinstance(operand, list | tuple) else [operand]
    ids: list[str] = []
    for item in items:
        scope = getattr(item, "_schedr_group", None)
        if isinstance(scope, GroupScope):
            check_same_dag(scope.dag, scope.id, "group")
            ends = require_active(f"`{what}`").ends(scope, upstream=upstream)
            if not ends:
                raise ValueError(
                    f"`{what}`: group `{scope.id}` has no tasks, so nothing can depend on it"
                )
            ids.extend(ends)
            continue
        task_id = getattr(item, "_schedr_task_id", None)
        if not isinstance(task_id, str):
            raise TypeError(f"`{what}` needs tasks or outputs, got {type(item).__name__}")
        ids.append(task_id)
    return ids


_PACKAGE = Path(__file__).resolve().parent


def _written_at() -> str:
    """Where the DAG file's statement being run is.

    Returns:
        `file:line` of the first caller outside schedr, or `?`.
    """
    frame: FrameType | None = sys._getframe(1)  # the cheap way to the caller's line
    while frame is not None and Path(frame.f_code.co_filename).resolve().is_relative_to(_PACKAGE):
        frame = frame.f_back
    if frame is None:
        return "?"
    return f"{Path(frame.f_code.co_filename).name}:{frame.f_lineno}"


def caller_file() -> str:
    """The file of the first caller outside schedr: the DAG folder's file being run.

    Returns:
        Its path as Python reports it, or ``""``.
    """
    frame: FrameType | None = sys._getframe(1)  # the cheap way to the caller's file
    while frame is not None and Path(frame.f_code.co_filename).resolve().is_relative_to(_PACKAGE):
        frame = frame.f_back
    return "" if frame is None else frame.f_code.co_filename


def _check_operand(operand: object, what: str) -> None:
    """Refuses a ``>>`` operand that is no task, output or group, where it is written."""
    items: Sequence[object] = operand if isinstance(operand, list | tuple) else [operand]
    for item in items:
        if isinstance(scope := getattr(item, "_schedr_group", None), GroupScope):
            check_same_dag(scope.dag, scope.id, "group")
            continue
        if not isinstance(getattr(item, "_schedr_task_id", None), str):
            raise TypeError(f"`{what}` needs tasks or outputs, got {type(item).__name__}")


def _groups_in(operand: object) -> set[str]:
    """The IDs of the groups among a ``>>`` operand."""
    items: Sequence[object] = operand if isinstance(operand, list | tuple) else [operand]
    return {
        scope.id
        for item in items
        if isinstance(scope := getattr(item, "_schedr_group", None), GroupScope)
    }


def task_ids_in(operand: object) -> list[str]:
    """Every task a ``>>`` operand involves: a group's members, a task's ID."""
    items: Sequence[object] = operand if isinstance(operand, list | tuple) else [operand]
    ids: list[str] = []
    for item in items:
        scope = getattr(item, "_schedr_group", None)
        if isinstance(scope, GroupScope):
            ids.extend(scope.members)
        elif isinstance(task_id := getattr(item, "_schedr_task_id", None), str):
            ids.append(task_id)
    return ids


def _has_group(*operands: object) -> bool:
    """Whether a group is among ``>>``'s operands."""
    for operand in operands:
        items: Sequence[object] = operand if isinstance(operand, list | tuple) else [operand]
        if any(isinstance(getattr(i, "_schedr_group", None), GroupScope) for i in items):
            return True
    return False


def order(upstream: object, downstream: object, what: str) -> None:
    """Records order-only dependencies: every downstream task runs after every upstream one.

    A group stands for its last tasks upstream and its first tasks downstream: a dependency
    on one is made when the DAG is complete, from all its edges (decision 56A).

    Args:
        upstream: Tasks, outputs (``f.on(X)`` too: then on those outcomes), groups, or lists
            of them.
        downstream: Tasks, outputs, groups, or lists of them.
        what: The operator, for messages.
    """
    builder = require_active(f"`{what}`")
    if _has_group(upstream, downstream):
        for operand in (upstream, downstream):
            _check_operand(operand, what)
        builder.group_dependencies.append((upstream, downstream, what, _written_at()))
        return
    ups: Sequence[object] = upstream if isinstance(upstream, list | tuple) else [upstream]
    downs = task_ids_of(downstream, what, upstream=False)
    for item in ups:
        on = tuple(getattr(item, "_schedr_on", ()))
        for up in task_ids_of(item, what):
            for down in downs:
                builder.add_edge(up, down, EdgeKind.ORDER, on)


def _wait_ms(max_wait: timedelta | None, task_id: str) -> int | None:
    """A step's ``max_wait`` in milliseconds, as the DAG JSON holds it.

    Raises:
        TypeError: If it isn't more than zero.
    """
    if max_wait is None:
        return None
    if max_wait <= timedelta(0):
        raise TypeError(f"`{task_id}`: `max_wait` must be more than zero")
    return round(max_wait / timedelta(milliseconds=1))


def _check_mapped_none(reference: OutputRef, expected: TypeDesc, where: str) -> None:
    """Refuses a parameter that can't take ``None`` for a skipped instance's element.

    Raises:
        TypeError: When the element type (or the indexed element) doesn't allow ``None``.
    """
    element = follow_path(expected, (0,)) if not reference.path else expected
    if element is None or is_assignable(ScalarType("none"), element):
        return
    raise TypeError(
        f"{where}: some instances of the mapped task `{reference.task}` may be skipped, and "
        f"`{reference_label(reference)}` has None for them; allow None "
        f"(`{type_name(element)} | None`{' in the list' if not reference.path else ''})"
    )
