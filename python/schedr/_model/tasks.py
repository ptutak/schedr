"""Tasks in DAG JSON (``schedr-model``, ``task.rs``): kind, what they run, resolved settings."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from schedr._model.events import EventSpec
from schedr._model.ids import validate_task_id
from schedr._model.parcels import ParcelKind, ReaderRef, TaskParcels, WaitForParcelsKind
from schedr._model.types import TypeDesc
from schedr._model.values import Reference, SecretDecl, Template, Value

DEFAULT_QUEUE = "default"
"""The queue a task goes to when it names none."""

DEFAULT_MAX_OUTPUT_SIZE = 1024 * 1024
"""The default output size limit in bytes (1 MiB)."""

DEFAULT_RETRY_DELAY_MS = 5 * 60 * 1000
"""The default delay between attempts in milliseconds (5 minutes)."""


DEFAULT_OUTCOMES: tuple[tuple[str, int | None], ...] = (("SUCCESS", 0),)
"""A task's outcomes when it declares none: ``SUCCESS``, exit code 0 for a command."""


MIN_MEMORY = 16 * 1024 * 1024
"""The smallest task memory budget: no Python process starts in less (the worker's own floor)."""


@dataclass(frozen=True, slots=True)
class ServiceUse:
    """A service a task, sensor or trigger calls (decision 536).

    Attributes:
        name: The extension.
        versions: The versions its calls may be made at, oldest first (decision 537).
    """

    name: str
    versions: tuple[str, ...]

    def to_json(self) -> dict[str, Any]:
        """As DAG JSON."""
        return {"name": self.name, "versions": list(self.versions)}


@dataclass(frozen=True, slots=True)
class TaskSettings:
    """A task's settings, resolved from its own arguments and the defaults that apply.

    Attributes:
        retries: How many times a failed attempt is retried.
        retry_delay_ms: The delay before each retry.
        timeout_ms: The attempt's timeout; ``None`` for none.
        queue: The queue the task goes to.
        max_output_size: The output size limit in bytes.
        preload: A Python task forks from the preloaded fork server (``False``: only from the
            bare one).
        fresh_process: A Python task is always a new process, never forked.
        run_if: Its trigger rule, ``none_failed`` or ``all_succeeded``.
        max_active: At most this many of its instances running at once, across all runs;
            ``None`` for no limit.
        max_active_per_run: The same within one run.
        memory_bytes: Its own memory budget (decision 436); ``None``: the worker's.
        hard_memory_limit: Also capped hard at ``memory_bytes`` (``RLIMIT_DATA``, decision 438).
        services: The extensions' services its Python code calls (decision 536).
    """

    retries: int = 0
    retry_delay_ms: int = DEFAULT_RETRY_DELAY_MS
    timeout_ms: int | None = None
    queue: str = DEFAULT_QUEUE
    max_output_size: int = DEFAULT_MAX_OUTPUT_SIZE
    preload: bool = True
    fresh_process: bool = False
    run_if: str = "none_failed"
    max_active: int | None = None
    max_active_per_run: int | None = None
    memory_bytes: int | None = None
    hard_memory_limit: bool = False
    services: tuple[ServiceUse, ...] = ()

    def __post_init__(self) -> None:
        """Checks that the numbers are in range.

        Raises:
            ValueError: For a negative count, delay or size, a non-positive timeout, or an
                empty queue name.
        """
        if self.retries < 0 or self.retry_delay_ms < 0 or self.max_output_size < 0:
            raise ValueError("retries, retry_delay and max_output_size must not be negative")
        if self.timeout_ms is not None and self.timeout_ms <= 0:
            raise ValueError(f"timeout must be positive, got {self.timeout_ms} ms")
        if not self.queue:
            raise ValueError("queue must not be empty")
        for name, limit in (
            ("max_active", self.max_active),
            ("max_active_per_run", self.max_active_per_run),
        ):
            if limit is not None and limit < 1:
                raise ValueError(f"{name} must be at least 1 or None, got {limit}")
        if self.memory_bytes is not None and self.memory_bytes < MIN_MEMORY:
            raise ValueError(
                f"memory must be at least 16 MiB (no Python process starts in less), got "
                f"{self.memory_bytes} bytes"
            )
        if self.hard_memory_limit and self.memory_bytes is None:
            raise ValueError("hard_memory_limit=True caps the task's memory: set memory= too")
        if self.run_if not in {"none_failed", "all_succeeded"}:
            raise ValueError(f"run_if must be none_failed or all_succeeded, got {self.run_if!r}")

    def to_json(self) -> dict[str, Any]:
        """The settings as DAG JSON.

        Returns:
            Every setting, ``timeout_ms`` as ``null`` when unset; ``run_if`` only when not
            the default.
        """
        result: dict[str, Any] = {
            "retries": self.retries,
            "retry_delay_ms": self.retry_delay_ms,
            "timeout_ms": self.timeout_ms,
            "queue": self.queue,
            "max_output_size": self.max_output_size,
            "preload": self.preload,
            "fresh_process": self.fresh_process,
        }
        if self.run_if != "none_failed":
            result["run_if"] = self.run_if
        if self.max_active is not None:
            result["max_active"] = self.max_active
        if self.max_active_per_run is not None:
            result["max_active_per_run"] = self.max_active_per_run
        if self.memory_bytes is not None:
            result["memory_bytes"] = self.memory_bytes
        if self.hard_memory_limit:
            result["hard_memory_limit"] = True
        if self.services:
            result["services"] = [service.to_json() for service in self.services]
        return result


@dataclass(frozen=True, slots=True)
class ShellCommand:
    """A string run by a shell; it takes no references (decision 99): values go in ``env``.

    Attributes:
        template: The command.
    """

    template: Template

    def templates(self) -> list[Template]:
        """The command line's templates.

        Returns:
            A one-element list.
        """
        return [self.template]

    def to_json(self) -> dict[str, Any]:
        """The command line as DAG JSON.

        Returns:
            ``{"shell": [...]}``.
        """
        return {"shell": self.template.to_json()}


@dataclass(frozen=True, slots=True)
class ArgvCommand:
    """A program and its arguments, run without a shell.

    Attributes:
        args: One template per argument; the first is the program.
    """

    args: Sequence[Template]

    def __post_init__(self) -> None:
        """Checks that there is a program.

        Raises:
            ValueError: If ``args`` is empty.
        """
        if not self.args:
            raise ValueError("an argument-list command needs at least the program")

    def templates(self) -> list[Template]:
        """The command line's templates.

        Returns:
            The arguments, in order.
        """
        return list(self.args)

    def to_json(self) -> dict[str, Any]:
        """The command line as DAG JSON.

        Returns:
            ``{"argv": [[...], ...]}``.
        """
        return {"argv": [a.to_json() for a in self.args]}


type CommandLine = ShellCommand | ArgvCommand
"""Any command line."""


@dataclass(frozen=True, slots=True)
class PythonKind:
    """A ``@task`` function, found by task ID when the runner imports the DAG file.

    Attributes:
        arguments: The arguments by parameter name.
        branch: A ``@branch`` task: its output is the downstream task IDs it chose.
    """

    arguments: Mapping[str, Value] = field(default_factory=dict)
    branch: bool = False

    def references(self) -> list[Reference]:
        """The arguments' references.

        Returns:
            Every reference, by parameter name order (as stored).
        """
        return [r for name in sorted(self.arguments) for r in self.arguments[name].references()]

    def to_json(self) -> dict[str, Any]:
        """The kind's fields as DAG JSON.

        Returns:
            ``{"kind": "python", "arguments": {...}}`` with names sorted, and ``"branch": true``
            for a ``@branch`` task.
        """
        arguments = {name: self.arguments[name].to_json() for name in sorted(self.arguments)}
        result: dict[str, Any] = {"kind": "python", "arguments": arguments}
        if self.branch:
            result["branch"] = True
        return result


class SensorMode(StrEnum):
    """How a wait step waits."""

    LOOP = "loop"
    """``@sensor``: its function does the waiting."""

    POKE = "poke"
    """``@sensor.poke``: schedr calls its function every ``every_ms``."""


@dataclass(frozen=True, slots=True)
class SensorKind:
    """A wait step, ``@sensor`` or ``@sensor.poke``: found by task ID, as a ``PythonKind``.

    Attributes:
        arguments: The arguments by parameter name.
        mode: How it waits.
        every_ms: How often to call it (``POKE``).
        max_wait_ms: How long it waits; ``None``: the worker's ``[sensors] default_max_wait``.
        wait_for: ``@sensor(wait_for=RunOf(...))``: the run it is called for (decision 353).
        batch_ms: ``@trigger.poke(batch=...)``: what its pokes return is gathered this long from
            the first item, then sent as one event (decision 352).
        in_flight: ``@trigger(in_flight=...)``: how many of its events may be on their way to
            the master; ``None``: 16.
    """

    arguments: Mapping[str, Value] = field(default_factory=dict)
    mode: SensorMode = SensorMode.LOOP
    every_ms: int | None = None
    max_wait_ms: int | None = None
    wait_for: SensorWaitFor | None = None
    batch_ms: int | None = None
    in_flight: int | None = None

    def references(self) -> list[Reference]:
        """The arguments' references.

        Returns:
            Every reference, by parameter name order (as stored).
        """
        found = [r for name in sorted(self.arguments) for r in self.arguments[name].references()]
        return found + ([] if self.wait_for is None else self.wait_for.references())

    def to_json(self) -> dict[str, Any]:
        """The kind's fields as DAG JSON.

        Returns:
            ``{"kind": "sensor", "arguments": {...}, "mode": ...}``, with ``every_ms`` and
            ``max_wait_ms`` where they are set.
        """
        arguments = {name: self.arguments[name].to_json() for name in sorted(self.arguments)}
        result: dict[str, Any] = {"kind": "sensor", "arguments": arguments, "mode": self.mode.value}
        if self.every_ms is not None:
            result["every_ms"] = self.every_ms
        if self.max_wait_ms is not None:
            result["max_wait_ms"] = self.max_wait_ms
        if self.wait_for is not None:
            result["wait_for"] = self.wait_for.to_json()
        if self.batch_ms is not None:
            result["batch_ms"] = self.batch_ms
        if self.in_flight is not None:
            result["in_flight"] = self.in_flight
        return result


@dataclass(frozen=True, slots=True)
class SensorWaitFor:
    """What an ``@sensor(wait_for=...)`` or ``@trigger(wait_for=...)`` is called for.

    A run of another DAG (``RunOf``, decision 353), or, with ``event_name``, an event posted
    (``EventNamed``, decision 354).

    Attributes:
        dag: The other DAG; ``None`` for an event.
        task: Its task; ``None``: the whole run.
        lag_ms: The run planned this long before the waiting run's; ``None``: the next to end.
        param: The function's parameter given the run or the event (its first).
        timeout_ms: ``wait_for=..., timeout=...``: how long one call may take.
        event: Which events, for an ``EventNamed``: a name or a prefix, and which messages.
        event_key: Its key; ``None``: any.
        parcels: Which of the DAG's readers, for a reader's Parcels (decision 549).
    """

    dag: str | None
    task: str | None
    lag_ms: int | None
    param: str
    timeout_ms: int | None = None
    event: EventSpec | None = None
    event_key: Value | None = None
    parcels: ReaderRef | None = None

    def references(self) -> list[Reference]:
        """Its event key's references.

        Returns:
            Those of the key, if it has one.
        """
        return [] if self.event_key is None else self.event_key.references()

    def to_json(self) -> dict[str, Any]:
        """As DAG JSON.

        Returns:
            ``{"run_of": {"dag": ...}, "param": ...}`` or
            ``{"event": {"name": ...}, "param": ...}``, with what is set.
        """
        shown: dict[str, Any]
        if self.parcels is not None:
            shown = {"parcels": self.parcels.to_json(), "param": self.param}
        elif self.event is not None:
            event = self.event.to_json()
            if self.event_key is not None:
                event["key"] = self.event_key.to_json()
            shown = {"event": event, "param": self.param}
        else:
            run_of: dict[str, Any] = {"dag": self.dag}
            if self.task is not None:
                run_of["task"] = self.task
            if self.lag_ms is not None:
                run_of["lag_ms"] = self.lag_ms
            shown = {"run_of": run_of, "param": self.param}
        if self.timeout_ms is not None:
            shown["timeout_ms"] = self.timeout_ms
        return shown


@dataclass(frozen=True, slots=True)
class ResourceRole:
    """A command's part in a resource, for ``schedr task-ctx resource set|get``.

    Attributes:
        cleanup_of: ``None`` for a ``CommandResource``'s setup; for a ``cleanup_command``, the
            resource's setup task.
    """

    cleanup_of: str | None = None

    def to_json(self) -> dict[str, str]:
        """The role as DAG JSON.

        Returns:
            ``{"role": "setup"}`` or ``{"role": "cleanup", "setup": ...}``.
        """
        if self.cleanup_of is None:
            return {"role": "setup"}
        return {"role": "cleanup", "setup": self.cleanup_of}


@dataclass(frozen=True, slots=True)
class CommandKind:
    """An inline command, run by the agent.

    Attributes:
        command: The command line.
        env: Extra environment variables for the process.
        connection_env: Connections given as variables and files, by prefix: the
            connection's name (``{"DB": "warehouse"}`` gives ``DB_URL``, ...).
        resource: Its part in a resource, if it has one.
    """

    command: CommandLine
    env: Mapping[str, Template] = field(default_factory=dict)
    connection_env: Mapping[str, str] = field(default_factory=dict)
    resource: ResourceRole | None = None

    def references(self) -> list[Reference]:
        """The command line's and the environment's references.

        Returns:
            Command line references first, then environment ones by variable name.
        """
        templates = [*self.command.templates(), *(self.env[k] for k in sorted(self.env))]
        return [r for t in templates for r in t.references()]

    def to_json(self) -> dict[str, Any]:
        """The kind's fields as DAG JSON.

        Returns:
            ``{"kind": "command", "command": ...}``, with ``env``, ``connection_env`` and
            ``resource`` when set.
        """
        result: dict[str, Any] = {"kind": "command", "command": self.command.to_json()}
        if self.env:
            result["env"] = {key: self.env[key].to_json() for key in sorted(self.env)}
        if self.connection_env:
            result["connection_env"] = {
                key: self.connection_env[key] for key in sorted(self.connection_env)
            }
        if self.resource is not None:
            result["resource"] = self.resource.to_json()
        return result


@dataclass(frozen=True, slots=True)
class WaitForKind:
    """``wait_for(RunOf(...))``: waits for a run of another DAG, ended by the master (decision 353).

    Attributes:
        dag: The DAG.
        task: Its task; ``None``: the whole run.
        lag_ms: The run planned this long before the waiting run's; ``None``: the next to end.
        max_wait_ms: How long it waits; ``None``: the master's ``[sensors] default_max_wait``.
    """

    dag: str
    task: str | None = None
    lag_ms: int | None = None
    max_wait_ms: int | None = None

    def references(self) -> list[Reference]:
        """It has no references.

        Returns:
            An empty list.
        """
        return []

    def to_json(self) -> dict[str, Any]:
        """The kind as DAG JSON.

        Returns:
            ``{"kind": "wait_for", "run_of": {"dag": ...}}``, with what is set.
        """
        run_of: dict[str, Any] = {"dag": self.dag}
        if self.task is not None:
            run_of["task"] = self.task
        if self.lag_ms is not None:
            run_of["lag_ms"] = self.lag_ms
        result: dict[str, Any] = {"kind": "wait_for", "run_of": run_of}
        if self.max_wait_ms is not None:
            result["max_wait_ms"] = self.max_wait_ms
        return result


@dataclass(frozen=True, slots=True)
class TriggerDagKind:
    """``TriggerDagOperator``: starts a run of another DAG, carried out by the master.

    Decisions 357-362 and 365: the run is ``chained`` to this one; its ID is the value.

    Attributes:
        dag: The DAG to start a run of.
        params: Its parameters, literals or references, checked against its schema when it runs.
        planned_for: The run's ``planned_for`` (a datetime or a reference); ``None``: this run's.
        wait: Whether it waits for the run to end.
        max_wait_ms: How long it waits; ``None``: the master's ``[sensors] default_max_wait``.
    """

    dag: str
    params: Mapping[str, Value] = field(default_factory=dict)
    planned_for: Value | None = None
    wait: bool = True
    max_wait_ms: int | None = None

    def references(self) -> list[Reference]:
        """The references of its parameters and its ``planned_for``.

        Returns:
            Each of them, in order.
        """
        found = [ref for key in sorted(self.params) for ref in self.params[key].references()]
        return found + ([] if self.planned_for is None else self.planned_for.references())

    def to_json(self) -> dict[str, Any]:
        """The kind as DAG JSON.

        Returns:
            ``{"kind": "trigger_dag", "dag": ...}``, with what is set.
        """
        result: dict[str, Any] = {"kind": "trigger_dag", "dag": self.dag}
        if self.params:
            result["params"] = {key: self.params[key].to_json() for key in sorted(self.params)}
        if self.planned_for is not None:
            result["planned_for"] = self.planned_for.to_json()
        if not self.wait:
            result["wait"] = False
        if self.max_wait_ms is not None:
            result["max_wait_ms"] = self.max_wait_ms
        return result


@dataclass(frozen=True, slots=True)
class WaitForEventKind:
    """``wait_for(EventNamed(...))``: waits for an event posted, ended by the master.

    Decision 354: the event is posted through the API.

    Attributes:
        event: Which events: a name or a prefix, and which messages.
        key: The key it matches (a literal string, the run's params, ``dag_ctx.run.id``,
            ``dag_ctx.dag_id``, ``dag_ctx.event.key`` or an upstream output); ``None``: any.
        max_wait_ms: How long it waits; ``None``: the master's ``[sensors] default_max_wait``.
    """

    event: EventSpec
    key: Value | None = None
    max_wait_ms: int | None = None

    def references(self) -> list[Reference]:
        """Its key's references.

        Returns:
            Those of the key, if it has one.
        """
        return [] if self.key is None else self.key.references()

    def to_json(self) -> dict[str, Any]:
        """The kind as DAG JSON.

        Returns:
            ``{"kind": "wait_for_event", "event": {"name": ...}}``, with what is set.
        """
        event = self.event.to_json()
        if self.key is not None:
            event["key"] = self.key.to_json()
        result: dict[str, Any] = {"kind": "wait_for_event", "event": event}
        if self.max_wait_ms is not None:
            result["max_wait_ms"] = self.max_wait_ms
        return result


@dataclass(frozen=True, slots=True)
class FirstOfKind:
    """``first_of`` and ``at_least``: ended by the master, no process (decision 347)."""

    at_least: int | None = None

    def references(self) -> list[Reference]:
        """It has no references: its edges say what it chooses from.

        Returns:
            An empty list.
        """
        return []

    def to_json(self) -> dict[str, Any]:
        """The kind as DAG JSON.

        Returns:
            ``{"kind": "first_of"}``, with ``at_least`` if it has a count.
        """
        result: dict[str, Any] = {"kind": "first_of"}
        if self.at_least is not None:
            result["at_least"] = self.at_least
        return result


@dataclass(frozen=True, slots=True)
class EmptyKind:
    """An ``EmptyOperator``: completed by the master, no process."""

    def references(self) -> list[Reference]:
        """An empty task has no references.

        Returns:
            An empty list.
        """
        return []

    def to_json(self) -> dict[str, Any]:
        """The kind as DAG JSON.

        Returns:
            ``{"kind": "empty"}``.
        """
        return {"kind": "empty"}


@dataclass(frozen=True, slots=True)
class ExtensionKind:
    """An extension's task (decision 510): run by a worker's plugin for ``name`` at ``version``.

    Attributes:
        name: The extension's name, as the workers' ``[extensions.<name>]``.
        version: The version it is written for, matched exactly.
        payload: What the plugin is asked to do: any JSON, stored and sent untouched.
        arguments: Its arguments by name (decision 538): constants or references to upstream
            outputs, resolved by the worker before the plugin is given them.
        signature: A typed plugin's fingerprint of its function (``connect_plugin``): the
            plugin serving it checks it is its own.
    """

    name: str
    version: str
    payload: object = None
    arguments: Mapping[str, Value] = field(default_factory=dict)
    signature: str | None = None

    def references(self) -> list[Reference]:
        """The arguments' references; the payload is plain JSON.

        Returns:
            Every reference, by argument name order.
        """
        return [r for name in sorted(self.arguments) for r in self.arguments[name].references()]

    def to_json(self) -> dict[str, Any]:
        """The kind as DAG JSON.

        Returns:
            ``{"kind": "extension", "name": ..., "version": ..., "payload": ...}``, and its
            ``"arguments"`` when it has any.
        """
        result: dict[str, Any] = {
            "kind": "extension",
            "name": self.name,
            "version": self.version,
            "payload": self.payload,
        }
        if self.arguments:
            result["arguments"] = {
                name: self.arguments[name].to_json() for name in sorted(self.arguments)
            }
        if self.signature is not None:
            result["signature"] = self.signature
        return result


@dataclass(frozen=True, slots=True)
class DeclaredTemplate:
    """An argument or variable as a ``schedr.toml`` declares it, in DAG JSON already.

    The agent read and checked it (decision 293); it is passed on as it came, and references
    nothing a DAG checks (no task's output).

    Attributes:
        json: Its DAG JSON (a template's parts).
    """

    json: Any

    def references(self) -> list[Reference]:
        """None a DAG checks.

        Returns:
            An empty list.
        """
        return []

    def to_json(self) -> Any:
        """Its DAG JSON, as it came.

        Returns:
            The JSON.
        """
        return self.json


@dataclass(frozen=True, slots=True)
class ScriptKind:
    """A script declared in a ``schedr.toml`` (decision 293), run by the agent.

    Attributes:
        job: Its declaration: ``<root>:<path>#<name>``.
        script: The script, relative to its script root.
        interpreter: The interpreter's name.
        args: Its arguments, each one argument.
        env: Extra environment variables.
        working_dir: Where it runs, relative to its script root.
        resource: Its part in a resource (``ScriptResource``, ``cleanup_script``).
    """

    job: str
    script: str
    interpreter: str
    args: Sequence[Template | DeclaredTemplate] = ()
    env: Mapping[str, Template | DeclaredTemplate] = field(default_factory=dict)
    working_dir: str = ""
    resource: ResourceRole | None = None

    def references(self) -> list[Reference]:
        """The arguments' and the environment's references.

        Returns:
            Argument references first, then environment ones by variable name.
        """
        templates = [*self.args, *(self.env[k] for k in sorted(self.env))]
        return [r for t in templates for r in t.references()]

    def to_json(self) -> dict[str, Any]:
        """The kind's fields as DAG JSON.

        Returns:
            ``{"kind": "script", "job": ..., ...}``, with ``args`` and ``env`` when set.
        """
        result: dict[str, Any] = {
            "kind": "script",
            "job": self.job,
            "script": self.script,
            "interpreter": self.interpreter,
            "working_dir": self.working_dir,
        }
        if self.args:
            result["args"] = [arg.to_json() for arg in self.args]
        if self.env:
            result["env"] = {key: self.env[key].to_json() for key in sorted(self.env)}
        if self.resource is not None:
            result["resource"] = self.resource.to_json()
        return result


type TaskKind = (
    PythonKind
    | SensorKind
    | CommandKind
    | ScriptKind
    | EmptyKind
    | FirstOfKind
    | WaitForKind
    | WaitForEventKind
    | WaitForParcelsKind
    | ParcelKind
    | TriggerDagKind
    | ExtensionKind
)
"""Any task kind."""


@dataclass(frozen=True, slots=True)
class ExpandProduct:
    """``.expand(name=values, ...)``: one instance per element of their cartesian product.

    Attributes:
        over: Each mapped argument's list (a literal, or a reference to a list), in the order
            written: the first varies slowest (decision 79).
    """

    over: Mapping[str, Value]

    def references(self) -> list[Reference]:
        """The references in what it maps over.

        Returns:
            They, in argument order.
        """
        return [r for value in self.over.values() for r in value.references()]

    def to_json(self) -> dict[str, Any]:
        """As DAG JSON.

        Returns:
            ``{"product": [{"name": name, "value": value}, ...]}``, in the order written.
        """
        return {
            "product": [
                {"name": name, "value": value.to_json()} for name, value in self.over.items()
            ]
        }


@dataclass(frozen=True, slots=True)
class ExpandKwargs:
    """``.expand_kwargs(values)``: one instance per dict of the list, its arguments.

    Attributes:
        over: The list of dicts (a literal, or a reference to one).
    """

    over: Value

    def references(self) -> list[Reference]:
        """The references in what it maps over.

        Returns:
            They, in order.
        """
        return self.over.references()

    def to_json(self) -> dict[str, Any]:
        """As DAG JSON.

        Returns:
            ``{"kwargs": value}``.
        """
        return {"kwargs": self.over.to_json()}


type Expand = ExpandProduct | ExpandKwargs
"""What a mapped task's instances vary over (decision 69)."""


DEFAULT_CLEANUP_RETRIES = 3
"""How many times a failed cleanup is retried: ``cleanup_retries``' default."""

DEFAULT_CLEANUP_RETRY_DELAY_MS = 30_000
"""The delay before each cleanup retry: ``cleanup_retry_delay``'s default."""


@dataclass(frozen=True, slots=True)
class CleanupScript:
    """A script as a task's cleanup (``[jobs.<name>.cleanup]``).

    Attributes:
        script: The script, relative to the task's script root.
        interpreter: The interpreter's name.
        args: Its arguments, as the declaration gives them.
    """

    script: str
    interpreter: str
    args: Sequence[DeclaredTemplate] = ()

    def to_json(self) -> dict[str, Any]:
        """The script as DAG JSON.

        Returns:
            ``{"script": ..., "interpreter": ...}``, with ``args`` when set.
        """
        result: dict[str, Any] = {"script": self.script, "interpreter": self.interpreter}
        if self.args:
            result["args"] = [arg.to_json() for arg in self.args]
        return result


@dataclass(frozen=True, slots=True)
class TaskCleanup:
    """A task's cleanup: ``finally`` for each of its attempts.

    Attributes:
        line: The command it runs; ``None``: the task's ``cleanup=`` function.
        timeout_ms: How long one try may run; ``None``: the worker's ``cleanup_timeout``.
        retries: How many times it is retried after a failed try, on the same worker.
        retry_delay_ms: The delay before each retry.
        handles: The handle types it takes: ``None`` any, empty none (a function without a
            ``handles`` parameter would never see them).
        anywhere: Whether it may run on another worker when its own is lost.
        script: The script it runs, instead of a command or the function.
        extension: An extension task's: its plugin run again with the handles (decision 510).
    """

    line: CommandLine | None = None
    timeout_ms: int | None = None
    retries: int = DEFAULT_CLEANUP_RETRIES
    retry_delay_ms: int = DEFAULT_CLEANUP_RETRY_DELAY_MS
    handles: tuple[str, ...] | None = None
    anywhere: bool = False
    script: CleanupScript | None = None
    extension: bool = False

    def references(self) -> list[Reference]:
        """The references of its command line.

        Returns:
            They, in order; none for a function.
        """
        if self.line is None:
            return []
        return [r for template in self.line.templates() for r in template.references()]

    def to_json(self) -> dict[str, Any]:
        """The cleanup as DAG JSON.

        Returns:
            Its ``run`` (``"python"``, ``"extension"``, ``{"command": ...}`` or
            ``{"script": ...}``), ``retries`` and ``retry_delay_ms``, with ``timeout_ms`` and
            ``handles`` when set.
        """
        run: str | dict[str, Any] = "extension" if self.extension else "python"
        if self.script is not None:
            run = {"script": self.script.to_json()}
        elif self.line is not None:
            run = {"command": self.line.to_json()}
        result: dict[str, Any] = {
            "run": run,
            "retries": self.retries,
            "retry_delay_ms": self.retry_delay_ms,
        }
        if self.timeout_ms is not None:
            result["timeout_ms"] = self.timeout_ms
        if self.handles is not None:
            result["handles"] = list(self.handles)
        if self.anywhere:
            result["anywhere"] = True
        return result


@dataclass(frozen=True, slots=True)
class Task:
    """A task of a DAG.

    Attributes:
        id: The task's ID, unique within its DAG.
        kind: Its kind and what it runs.
        output_type: The type of its output.
        settings: Its resolved settings.
        outcomes: Its outcomes, each a name and, for a command, the exit code meaning it.
        group: The group it belongs to (the innermost), if any.
        expand: What its instances vary over, for a mapped task.
        secrets: The secrets it declares (``secrets=``), read on demand.
        connections: The connections it opens (``connections=``), by name (decision 179).
        cleanup: What runs after each of its attempts (``cleanup=``), if anything.
        parcels: ``@task(parcels=orders.parcels(...))``: the reader whose Parcels its first
            attempt takes (decision 549).
    """

    id: str
    kind: TaskKind
    output_type: TypeDesc
    settings: TaskSettings = field(default_factory=TaskSettings)
    outcomes: tuple[tuple[str, int | None], ...] = DEFAULT_OUTCOMES
    group: str | None = None
    expand: Expand | None = None
    secrets: tuple[SecretDecl, ...] = ()
    connections: tuple[str, ...] = ()
    cleanup: TaskCleanup | None = None
    parcels: TaskParcels | None = None

    def __post_init__(self) -> None:
        """Validates the task ID.

        Raises:
            IdError: If it is invalid.
        """
        validate_task_id(self.id)

    def references(self) -> list[Reference]:
        """Every reference the task uses.

        Returns:
            The kind's references, those of what it is mapped over, then its cleanup's.
        """
        mapped = self.expand.references() if self.expand is not None else []
        cleanup = self.cleanup.references() if self.cleanup is not None else []
        return [*self.kind.references(), *mapped, *cleanup]

    def to_json(self) -> dict[str, Any]:
        """The task as DAG JSON (the kind's fields are flattened into it).

        Returns:
            ``{"id": ..., "kind": ..., ..., "settings": ..., "output_type": ...}``, with
            ``"outcomes": [...]`` when they aren't just ``SUCCESS`` on exit 0 and ``"group"``
            when it is in one.
        """
        result: dict[str, Any] = {
            "id": self.id,
            **self.kind.to_json(),
            "settings": self.settings.to_json(),
            "output_type": self.output_type.to_json(),
        }
        if self.outcomes != DEFAULT_OUTCOMES:
            result["outcomes"] = [
                {"name": name} if code is None else {"name": name, "exit_code": code}
                for name, code in self.outcomes
            ]
        if self.group is not None:
            result["group"] = self.group
        if self.expand is not None:
            result["expand"] = self.expand.to_json()
        if self.secrets:
            result["secrets"] = [declared.to_json() for declared in self.secrets]
        if self.connections:
            result["connections"] = list(self.connections)
        if self.cleanup is not None:
            result["cleanup"] = self.cleanup.to_json()
        if self.parcels is not None:
            result["parcels"] = self.parcels.to_json()
        return result
