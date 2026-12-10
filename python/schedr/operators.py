"""Operators: the task kinds other than Python functions.

``CommandOperator`` runs an inline command; ``ScriptOperator`` a script declared in a
``schedr.toml``; ``EmptyOperator`` does nothing and is completed by the master. Operators
can't be subclassed: reuse is by composition, e.g. a function that creates tasks (see
archive/PROJECT.md, Native API: no custom operators).
"""

import dataclasses
import json
import re
import unicodedata
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from string.templatelib import Template as TString
from typing import Any, Self

from schedr import _build, _secrets
from schedr._model import (
    ArgvCommand,
    CleanupScript,
    CommandKind,
    DeclaredTemplate,
    EdgeKind,
    EmptyKind,
    ExtensionKind,
    ResourceRole,
    ScalarType,
    ScriptKind,
    SecretDecl,
    SecretPrefixDecl,
    SecretRef,
    ShellCommand,
    Template,
    TypeDesc,
    registry,
)
from schedr._secrets import SecretsArg
from schedr._serialization.describe import describe
from schedr._templates import is_tstring, shell_text
from schedr.connections import ConnectionBase, ConnectionsArg, declared_connections
from schedr.outcomes import (
    DefaultOutcome,
    Done,
    Outcome,
    RunIf,
    for_command,
    from_declaration,
    from_return_type,
)
from schedr.tasks import Output, TaskFunction
from schedr.types import Json, ProcessResult

_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class Operator:
    """The base of the operator classes; not for subclassing outside schedr."""

    _task_id: str
    _dag: _build.DagBuilder

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Refuses subclasses outside schedr.

        Raises:
            TypeError: For a subclass defined outside the ``schedr`` package.
        """
        if not cls.__module__.startswith("schedr."):
            raise TypeError(
                f"custom operators are not supported (`{cls.__name__}`): create tasks in a "
                "function instead, or share a @task function"
            )
        super().__init_subclass__(**kwargs)

    @property
    def task_id(self) -> str:
        """The task's ID."""
        return self._task_id

    @property
    def _schedr_dag_id(self) -> str | None:
        """The DAG the task belongs to, checked when a branch returns it (B126)."""
        return self._dag.dag_id if self._dag is not None else None

    @property
    def _schedr_task_id(self) -> str:
        _build.check_same_dag(self._dag, self._task_id)
        return self._task_id

    def _on(self, members: tuple[Outcome, ...]) -> Output[Any]:
        """The task's output narrowed to ``members`` (see ``Output.on``)."""
        return Output[Any](self._task_id, dag=self._dag).on(*members)

    def _outcome(self) -> object:
        """The task's outcome as data (see ``Output.outcome``)."""
        return Output[Any](self._task_id, dag=self._dag).outcome

    def __rshift__(self, other: object) -> object:
        """``self >> other``: ``other`` runs after this task.

        Returns:
            ``other``, so dependencies can be chained.
        """
        _build.order(self, other, ">>")
        return other

    def __rrshift__(self, other: object) -> Self:
        """``[a, b] >> self``: this task runs after the tasks in the list.

        Returns:
            This task.
        """
        _build.order(other, self, ">>")
        return self

    def __lshift__(self, other: object) -> object:
        """``self << other``: this task runs after ``other``.

        Returns:
            ``other``.
        """
        _build.order(other, self, "<<")
        return other

    def __rlshift__(self, other: object) -> Self:
        """``[a, b] << self``: the tasks in the list run after this task.

        Returns:
            This task.
        """
        _build.order(self, other, "<<")
        return self

    def __repr__(self) -> str:
        """A readable form, e.g. ``CommandOperator('notify')``."""
        return f"{type(self).__name__}({self._task_id!r})"


def _connection_env(
    given: Mapping[str, ConnectionBase[object] | str],
    env: Mapping[str, Template],
    where: str,
) -> dict[str, str]:
    """``connections={"DB": warehouse}``: each prefix to its connection's name, checked.

    Args:
        given: The prefixes and their connections (or names).
        env: The task's ``env=``, whose names a connection's variables mustn't take.
        where: The task, for messages.

    Returns:
        The connection's name by prefix.

    Raises:
        TypeError: For a prefix that isn't a string, or a value that isn't a connection.
        ValueError: For a prefix that can't start a variable's name, or one taken by ``env=``.
    """
    names: dict[str, str] = {}
    for prefix, connection in given.items():
        if not isinstance(prefix, str):
            raise TypeError(f"{where}: connections=: a prefix is a string, not {prefix!r}")
        if not _ENV_NAME.fullmatch(prefix):
            raise ValueError(
                f"{where}: connections=: `{prefix}`: a prefix is letters, digits and `_`, not "
                "starting with a digit"
            )
        if prefix.upper().startswith("SCHEDR"):
            raise ValueError(
                f"{where}: connections=: `{prefix}`: prefixes starting with SCHEDR are schedr's own"
            )
        taken = sorted(name for name in env if name.startswith(f"{prefix}_"))
        if taken:
            raise ValueError(
                f"{where}: `{taken[0]}` in env= starts with the prefix `{prefix}` of a "
                "connection's variables: rename one"
            )
        # One given: one name back (`None` only when nothing is).
        (names[prefix],) = declared_connections([connection], where) or ("",)
    return names


def _command_line(
    command: object, name: str, where: str, upstream: list[_build.Upstream]
) -> ShellCommand | ArgvCommand:
    """A command line as written: a shell string, or a list of arguments, without secrets.

    Args:
        command: The value given.
        name: The argument it was given in, for messages.
        where: The task, for messages.
        upstream: Takes the outputs it references.

    Returns:
        The command line.

    Raises:
        TypeError: For a value of the wrong type, or a secret in it.
    """
    line: ShellCommand | ArgvCommand
    if isinstance(command, str):
        line = ShellCommand(Template([command]))
    elif is_tstring(command):
        line = ShellCommand(Template([shell_text(command, where)]))  # type: ignore[arg-type]
    elif isinstance(command, Sequence):
        line = ArgvCommand(
            [
                _build.to_template(arg, f"{where}, {name}[{i}]", upstream)
                for i, arg in enumerate(command)
            ]
        )
    else:
        raise TypeError(f"{where}: {name} must be a string, a t-string or a list")
    for template in line.templates():
        for reference in template.references():
            if isinstance(reference, SecretRef):
                raise TypeError(
                    f"{where}: `{reference.label()}` in the {name} line (anyone on the "
                    "machine could read it in the process list): pass it in `env=`, or "
                    "declare it in `secrets=` and read it with `schedr task-ctx secret get`"
                )
    return line


def _cleanup_wanted(
    cleanup: object,
    handles: Sequence[str] | None,
    where: str,
    upstream: list[_build.Upstream],
) -> _build.CleanupWanted | None:
    """A command task's cleanup, from ``cleanup=`` and ``cleanup_handles=``."""
    if cleanup is None:
        if handles is not None:
            raise TypeError(f"{where}: `cleanup_handles` without `cleanup=`")
        return None
    if isinstance(handles, str):
        raise TypeError(f"{where}: cleanup_handles must be a list of type names")
    names = None if handles is None else tuple(handles)
    for name in names or ():
        if not isinstance(name, str) or not name:
            raise TypeError(f"{where}: cleanup_handles: {name!r} isn't a type name")
    return _build.CleanupWanted(_command_line(cleanup, "cleanup", where, upstream), names)


@dataclass(frozen=True, slots=True)
class CommandSettings:
    """What a command task takes besides its command line, as given.

    Attributes:
        env: Extra environment variables.
        options: Its options, but secrets and connections.
        secrets: Its ``secrets=``.
        connections: Its ``connections=``.
        cleanup: Its per-task ``cleanup=`` command.
        cleanup_handles: Its ``cleanup_handles=``.
        outcomes: Its ``outcomes=``.
        output_type: Its output's type: its ``ProcessResult``, unless it is a resource's setup.
        resource: Its part in a resource.
    """

    env: Mapping[str, object] | None = None
    options: _build.TaskOptions = field(default_factory=_build.TaskOptions)
    secrets: SecretsArg = None
    connections: ConnectionsArg | Mapping[str, ConnectionBase[object] | str] = None
    cleanup: str | TString | Sequence[object] | None = None
    cleanup_handles: Sequence[str] | None = None
    outcomes: type[Outcome] | None = None
    output_type: TypeDesc = field(default_factory=lambda: ScalarType("process_result"))
    resource: ResourceRole | None = None


def add_command(
    builder: _build.DagBuilder,
    task_id: str,
    command: str | TString | Sequence[object],
    settings: CommandSettings,
) -> str:
    """Adds a command task, and the data edges from the outputs its templates reference.

    Args:
        builder: The DAG.
        task_id: Its ID, qualified.
        command: A shell string, or a list of arguments.
        settings: The rest.

    Returns:
        Its ID.

    Raises:
        TypeError: For a command or environment value of the wrong type.
        ValueError: For an invalid environment variable name.
    """
    upstream: list[_build.Upstream] = []
    where = f"task `{task_id}`"
    line = _command_line(command, "command", where, upstream)
    wanted = _cleanup_wanted(settings.cleanup, settings.cleanup_handles, where, upstream)
    variables: dict[str, Template] = {}
    for name, value in (settings.env or {}).items():
        if not isinstance(name, str) or not _ENV_NAME.fullmatch(name):
            raise ValueError(f"{where}: `{name}` is not a valid environment variable name")
        variables[name] = _build.to_template(value, f"{where}, env[{name!r}]", upstream)
    cleanup_templates = wanted.line.templates() if wanted and wanted.line else []
    for template in [*line.templates(), *variables.values(), *cleanup_templates]:
        _build.check_template_references(builder, template, where)
    connections = settings.connections
    connection_env: dict[str, str] = {}
    if isinstance(connections, Mapping):
        connection_env = _connection_env(connections, variables, where)
        connections = list(dict.fromkeys(connection_env.values()))
    given = settings.options
    # Options built already (a resource's cleanup inherits its setup's) are kept.
    options = dataclasses.replace(
        given,
        secrets=given.secrets
        if settings.secrets is None and given.secrets is not None
        else _secrets.declared(settings.secrets, where),
        connections=given.connections
        if connections is None and given.connections is not None
        else declared_connections(connections, where),
    )
    _build.hint_unmapped_per_run(options, task_id, stacklevel=3)
    spec = for_command(settings.outcomes, where)
    builder.add_task(
        task_id,
        CommandKind(line, variables, connection_env, settings.resource),
        settings.output_type,
        options,
        spec,
        cleanup=wanted,
    )
    for up, on in dict.fromkeys(upstream):
        builder.add_edge(up, task_id, EdgeKind.DATA, on)
    return task_id


class _ProcessOperator[E: Outcome = DefaultOutcome](Operator):
    """A task run as a process, whose output is its ``ProcessResult``."""

    @property
    def output(self) -> ProcessResult:
        """The process's output: a reference, read by type checkers as its value."""
        return Output[ProcessResult](self._task_id, dag=self._dag)  # type: ignore[return-value]

    def on(self, *members: E) -> ProcessResult:
        """The output, depended on only for these outcomes (see ``Output.on``).

        Args:
            *members: Members of its ``outcomes=`` enum (``DefaultOutcome.SUCCESS`` without).

        Returns:
            The narrowed reference, e.g. ``probe.on(Check.CHANGED) >> notify``.
        """
        return self._on(members)  # type: ignore[return-value]

    @property
    def outcome(self) -> E:
        """The process's outcome as data, for a task taking its ``Outcome`` enum."""
        return self._outcome()  # type: ignore[return-value]

    @property
    def stdout(self) -> str:
        """The process's standard output: a reference, read by type checkers as its value."""
        return Output[str](self._task_id, ("stdout",), dag=self._dag)  # type: ignore[return-value]

    @property
    def stderr(self) -> str:
        """The process's standard error: a reference, read by type checkers as its value."""
        return Output[str](self._task_id, ("stderr",), dag=self._dag)  # type: ignore[return-value]


class CommandOperator[E: Outcome = DefaultOutcome](_ProcessOperator[E]):
    """Runs an inline command.

    A string is run by a shell, and takes no placeholders (a t-string with one is refused):
    the shell would read a value as code. A list is a program and its arguments, run without a
    shell (each element one argument, so nothing needs quoting). List elements and ``env``
    values may be strings, t-strings or references, filled in at run time; a shell command
    reads values from ``env`` (``command='./notify.sh "$URL"', env={"URL": out.report_url}``).
    The output is a ``ProcessResult``; ``.stdout`` and ``.stderr`` reference its parts.

    Args:
        task_id: The task's ID.
        command: A shell string, or a list of arguments.
        env: Extra environment variables for the process.
        retries: How many times a failed attempt is retried.
        retry_delay: The delay before each retry.
        timeout: The attempt's timeout.
        queue: The queue the task goes to.
        max_output_size: The output size limit in bytes (per stream).
        outcomes: An ``Outcome`` enum: its members' values are the exit codes meaning them
            (each a success with that outcome, any other code a failure). Default: ``SUCCESS``
            on 0. Type checkers then read the operator as ``CommandOperator[Check]``: ``.on``
            takes that enum's members and ``.outcome`` is one.
        run_if: When it runs, from its upstream edges (default ``RunIf.NONE_FAILED``).
        max_active: At most this many running at once, across all runs (``None``: no limit).
        max_active_per_run: Accepted for symmetry with ``@task``; an operator isn't mapped,
            so it limits nothing (a ``DagHint`` says so).
        memory: Its own memory budget (bytes or a size such as ``"2GiB"``), as ``@task``'s.
        hard_memory_limit: Also cap the command hard at ``memory``, as ``@task``'s.
        secrets: The secrets the command reads on demand, with ``schedr task-ctx secret get``
            (never in its environment): ``secrets['path']['key']``, ``'path#key'``,
            ``'path'`` (every key) or ``SecretPrefix(...)``. A secret it gets in ``env`` needs no
            declaring; one in the command line is refused (the process list shows it).
        connections: The connections it reads with ``schedr task-ctx connection NAME``,
            each the ``@connection`` function or its name; or a dict of prefix to connection
            (``{"DB": warehouse}``), each given as variables (``DB_URL``, ...) and the files
            its tools read, written for the attempt and removed after it.
        cleanup: A command run after each attempt, whatever its end, like ``finally``: the
            same rules as ``command``, the same environment. It reads what the attempt
            registered (``schedr task-ctx cleanup add``) with ``schedr task-ctx cleanup list``.
        cleanup_timeout: How long one try of the cleanup may run (default: the worker's
            ``cleanup_timeout``: 5 minutes, or less to fit in its grace period).
        cleanup_retries: How many times a failed cleanup is retried (default 3).
        cleanup_retry_delay: The delay before each cleanup retry (default 30 seconds).
        cleanup_anywhere: Whether the cleanup may run on another worker when this one is lost
            (default no: only you know whether it depends on where the task ran).
        cleanup_handles: The handle types the attempt may register; default: any.
        uses: The resources it needs (decision 259).

    Raises:
        RuntimeError: Outside ``with Dag(...)``.
        TypeError: For a command or environment value of the wrong type.
        ValueError: For an empty argument list or an invalid environment variable name.
    """

    def __init__(  # noqa: PLR0913 (the task's options, by keyword)
        self,
        task_id: str,
        command: str | TString | Sequence[object],
        *,
        env: Mapping[str, object] | None = None,
        retries: int | None = None,
        retry_delay: timedelta | None = None,
        timeout: timedelta | None = None,
        queue: str | None = None,
        max_output_size: int | None = None,
        outcomes: type[E] | None = None,
        run_if: RunIf | None = None,
        max_active: int | None = None,
        max_active_per_run: int | None = None,
        memory: int | str | None = None,
        hard_memory_limit: bool | None = None,
        secrets: SecretsArg = None,
        connections: ConnectionsArg | Mapping[str, ConnectionBase[object] | str] = None,
        cleanup: str | TString | Sequence[object] | None = None,
        cleanup_timeout: timedelta | None = None,
        cleanup_retries: int | None = None,
        cleanup_retry_delay: timedelta | None = None,
        cleanup_anywhere: bool | None = None,
        uses: Sequence[object] | None = None,
        cleanup_handles: Sequence[str] | None = None,
    ) -> None:
        """Records the command task in the DAG being defined."""
        builder = _build.require_active("CommandOperator")
        self._task_id = add_command(
            builder,
            builder.qualified(task_id),
            command,
            CommandSettings(
                env=env,
                options=_build.TaskOptions(
                    retries,
                    retry_delay,
                    timeout,
                    queue,
                    max_output_size,
                    run_if=run_if,
                    max_active=max_active,
                    max_active_per_run=max_active_per_run,
                    memory=_build.memory_size(memory, f"task `{task_id}`"),
                    hard_memory_limit=hard_memory_limit,
                    cleanup_timeout=cleanup_timeout,
                    cleanup_retries=cleanup_retries,
                    cleanup_retry_delay=cleanup_retry_delay,
                    cleanup_anywhere=cleanup_anywhere,
                    uses=None if uses is None else tuple(uses),
                ),
                secrets=secrets,
                connections=connections,
                cleanup=cleanup,
                cleanup_handles=cleanup_handles,
                outcomes=outcomes,
            ),
        )
        self._dag = builder


def _declared_secret(item: Mapping[str, Any]) -> SecretDecl:
    """A secret a ``schedr.toml`` declares, from the agent's JSON."""
    if item.get("kind") == "prefix":
        return SecretPrefixDecl(item["prefix"], item.get("storage"))
    return SecretRef(item["path"], item.get("key"), item.get("storage"))


def _millis(value: object) -> timedelta | None:
    return None if value is None else timedelta(milliseconds=int(str(value)))


def _declaration(reference: str, where: str) -> Mapping[str, Any] | None:
    """The declaration ``reference`` names, asked of the agent while the runner parses.

    Returns:
        The declaration; ``None`` outside a parse (a task's runner importing its DAG file, a
        test), where the task is only named.

    Raises:
        TypeError: For a reference that isn't a string.
        LookupError: For one the agent can't find.
    """
    if not isinstance(reference, str):
        raise TypeError(f"{where}: the reference is a string, `<root>:<path>#<job>`")
    ask = registry.script_asker()
    if ask is None:
        return None
    answer = ask(reference)
    if answer.get("type") == "script_not_found":
        raise LookupError(f"{where}: {answer.get('message', reference)}")
    return answer


@dataclass(frozen=True, slots=True)
class ScriptSettings:
    """What a script task takes besides its declaration, as given.

    Attributes:
        options: Its own options: they win over the declaration's.
        args: Its ``args=``; ``None``: the declared ones.
        env: Its ``env=``, merged over the declared ones.
        secrets: Its ``secrets=``, added to the declared ones.
        outcomes: Its ``outcomes=``, instead of the declared ones.
        output_type: Its output's type: its ``ProcessResult``, unless it is a resource's setup.
        fallback: What the declaration leaves out takes from here, then the DAG's defaults.
        resource: Its part in a resource, if any.
    """

    options: _build.TaskOptions
    args: Sequence[object] | None = None
    env: Mapping[str, object] | None = None
    secrets: SecretsArg = None
    outcomes: type[Outcome] | None = None
    output_type: TypeDesc = field(default_factory=lambda: ScalarType("process_result"))
    fallback: _build.TaskOptions = field(default_factory=_build.TaskOptions)
    resource: ResourceRole | None = None


def _declared_cleanup(
    declared: Mapping[str, Any], where: str, given: _build.TaskOptions
) -> tuple[_build.CleanupWanted | None, _build.TaskOptions]:
    """A declaration's ``[cleanup]``, and its settings as options."""
    cleanup = declared.get("cleanup")
    if cleanup is None:
        unused = given.cleanup_set()
        if unused is not None:
            raise TypeError(f"{where}: `{unused}`, but its declaration has no `[cleanup]`")
        return None, _build.TaskOptions()
    handles = cleanup.get("handles")
    wanted = _build.CleanupWanted(
        handles=None if handles is None else tuple(handles),
        script=CleanupScript(
            cleanup["script"],
            cleanup["interpreter"],
            tuple(DeclaredTemplate(arg) for arg in cleanup.get("args", [])),
        ),
    )
    return wanted, _build.TaskOptions(
        cleanup_timeout=_millis(cleanup.get("timeout_ms")),
        cleanup_retries=cleanup.get("retries"),
        cleanup_retry_delay=_millis(cleanup.get("retry_delay_ms")),
        cleanup_anywhere=cleanup.get("anywhere"),
    )


def _refuse_for_resource(
    declared: Mapping[str, Any], job: str, where: str, role: ResourceRole | None
) -> None:
    """A resource's setup and cleanup succeed only on exit 0, and a cleanup has no cleanup.

    Raises:
        TypeError: For a declaration that says otherwise (decision 312).
    """
    if role is None:
        return
    if declared.get("outcomes"):
        raise TypeError(
            f"{where}: `{job}` declares `[outcomes]`, but a resource's setup and cleanup succeed "
            "only on exit code 0: declare the script again without them"
        )
    if role.cleanup_of is not None and declared.get("cleanup") is not None:
        raise TypeError(
            f"{where}: `{job}` declares `[cleanup]`, but a resource's cleanup has no cleanup of "
            "its own: declare the script again without it"
        )


def add_script(builder: _build.DagBuilder, task_id: str, job: str, settings: ScriptSettings) -> str:
    """Adds a script task from its declaration, and the data edges its templates reference.

    Args:
        builder: The DAG.
        task_id: Its ID, qualified.
        job: The declaration's reference.
        settings: The rest.

    Returns:
        Its ID.

    Raises:
        TypeError: For an argument or environment value of the wrong type, or a declaration
            this use can't take.
        ValueError: For an invalid environment variable name.
        LookupError: For a declaration the worker parsing the file doesn't have.
    """
    where = f"task `{task_id}`"
    found = _declaration(job, where)
    declared = found or {}
    _refuse_for_resource(declared, job, where, settings.resource)
    args = settings.args
    upstream: list[_build.Upstream] = []
    if isinstance(args, str):
        raise TypeError(f"{where}: args= is a list of arguments, not a string")
    given_args = [
        _build.to_template(arg, f"{where}, args[{i}]", upstream) for i, arg in enumerate(args or ())
    ]
    given_env: dict[str, Template] = {}
    for name, value in (settings.env or {}).items():
        if not isinstance(name, str) or not _ENV_NAME.fullmatch(name):
            raise ValueError(f"{where}: `{name}` is not a valid environment variable name")
        given_env[name] = _build.to_template(value, f"{where}, env[{name!r}]", upstream)
    for template in [*given_args, *given_env.values()]:
        _build.check_template_references(builder, template, where)
    kind = ScriptKind(
        job=str(declared.get("job", job)),
        script=str(declared.get("script", "")),
        interpreter=str(declared.get("interpreter", "")),
        args=given_args
        if args is not None
        else [DeclaredTemplate(arg) for arg in declared.get("args", [])],
        env={
            **{name: DeclaredTemplate(v) for name, v in declared.get("env", {}).items()},
            **given_env,
        },
        working_dir=str(declared.get("working_dir", "")),
        resource=settings.resource,
    )
    given = settings.options
    if found is None:
        # Only named (decision 306): what a `cleanup_*` setting would apply to isn't known here.
        given = dataclasses.replace(
            given,
            cleanup_timeout=None,
            cleanup_retries=None,
            cleanup_retry_delay=None,
            cleanup_anywhere=None,
        )
    wanted, cleanup_settings = _declared_cleanup(declared, where, given)
    own = given.secrets if given.secrets is not None else _secrets.declared(settings.secrets, where)
    both = [*(_declared_secret(item) for item in declared.get("secrets", [])), *own]
    options = dataclasses.replace(
        given.over(
            dataclasses.replace(
                cleanup_settings,
                retries=declared.get("retries"),
                retry_delay=_millis(declared.get("retry_delay_ms")),
                timeout=_millis(declared.get("timeout_ms")),
                queue=declared.get("queue"),
                max_output_size=declared.get("max_output_size"),
            )
        ).over(settings.fallback),
        secrets=tuple(dict.fromkeys(both)),
    )
    _build.hint_unmapped_per_run(options, task_id, stacklevel=3)
    builder.add_task(
        task_id,
        kind,
        settings.output_type,
        options,
        for_command(settings.outcomes, where)
        if settings.outcomes is not None
        else from_declaration(declared.get("outcomes", [])),
        cleanup=wanted,
    )
    for up, on in dict.fromkeys(upstream):
        builder.add_edge(up, task_id, EdgeKind.DATA, on)
    return task_id


def _script_reader(
    parcels: object, max_wait: timedelta | None, task_id: str
) -> _build.ReaderSource | None:
    """A script's ``parcels=`` (decision 549), its Parcels read by ``schedr-ctx parcels list``.

    Args:
        parcels: What was given: a Parcels reader, or nothing.
        max_wait: How long its first attempt waits: only with a reader, as a task's.
        task_id: The script's task, for the messages.

    Returns:
        The reader, or nothing.

    Raises:
        TypeError: ``parcels=`` isn't a reader, or ``max_wait`` is given without one.
    """
    from schedr.parcels import ParcelReader  # noqa: PLC0415 (it imports this module)

    if parcels is not None and not isinstance(parcels, ParcelReader):
        raise TypeError(
            f"ScriptOperator `{task_id}`: `parcels=` takes a Parcels reader, "
            f"orders.parcels(...), got {parcels!r}"
        )
    if max_wait is not None and parcels is None:
        raise TypeError(f"ScriptOperator `{task_id}`: only a script with `parcels=` has `max_wait`")
    return parcels


class ScriptOperator[E: Outcome = DefaultOutcome](_ProcessOperator[E]):
    """Runs a script declared in a ``schedr.toml`` of a script root (decision 293).

    The declaration gives the script, its interpreter, its arguments, its environment, its
    secrets and its settings; the operator may change them: ``args`` replaces the declared
    arguments, ``env`` adds variables (and replaces those of the same name), ``secrets`` adds
    declarations; ``retries`` and the other settings win over the declaration's, which win over
    the DAG's defaults. The output is a ``ProcessResult``, as a ``CommandOperator``'s.

    A declared ``[outcomes]`` applies as it is: its exit codes are successes. To route on them,
    give ``outcomes=`` an enum, which replaces them. A declared ``[cleanup]`` runs after each
    attempt; the operator may change its settings, not its script.

    Args:
        task_id: The task's ID.
        job: The declaration: ``"<root>:<path>/schedr.toml#<name>"``, or the absolute
            path of the ``schedr.toml`` in a script root, then ``#<name>``.
        args: Its arguments instead of the declared ones; each a string, a t-string or a
            reference, one argument (never a shell string).
        env: Environment variables added to (or replacing) the declared ones.
        secrets: Secrets declared besides the declared ones (as ``CommandOperator``'s).
        retries: How many times a failed attempt is retried.
        retry_delay: The delay before each retry.
        timeout: The attempt's timeout.
        queue: The queue the task goes to.
        max_output_size: The output size limit in bytes (per stream).
        outcomes: An ``Outcome`` enum of exit codes, as ``CommandOperator``'s, instead of the
            declared ones.
        run_if: When it runs, from its upstream edges (default ``RunIf.NONE_FAILED``).
        max_active: At most this many running at once, across all runs (``None``: no limit).
        max_active_per_run: Accepted for symmetry; an operator isn't mapped (a ``DagHint``
            says so).
        memory: Its own memory budget (bytes or a size such as ``"2GiB"``), as ``@task``'s.
        hard_memory_limit: Also cap the script hard at ``memory``, as ``@task``'s.
        cleanup_timeout: How long one try of the declared cleanup may run.
        cleanup_retries: How many times the declared cleanup is retried.
        cleanup_retry_delay: The delay before each of its retries.
        cleanup_anywhere: Whether it may run on another worker when this one is lost.
        uses: The resources it needs (decision 259).
        parcels: A depot's or reply box's reader, ``orders.parcels(...)`` (decision 549): its
            first attempt starts once the reader takes Parcels, which the script reads with
            ``schedr-ctx parcels list``.
        max_wait: How long its first attempt waits for them (``parcels=`` only);
            ``[sensors] default_max_wait`` when not given.

    Raises:
        RuntimeError: Outside ``with Dag(...)``.
        TypeError: For an argument or environment value of the wrong type, or a ``cleanup_*``
            setting on a declaration without ``[cleanup]``.
        ValueError: For an invalid environment variable name.
        LookupError: For a declaration the worker parsing the file doesn't have.
    """

    def __init__(  # noqa: PLR0913 (the task's options, by keyword)
        self,
        task_id: str,
        job: str,
        *,
        args: Sequence[object] | None = None,
        env: Mapping[str, object] | None = None,
        secrets: SecretsArg = None,
        retries: int | None = None,
        retry_delay: timedelta | None = None,
        timeout: timedelta | None = None,
        queue: str | None = None,
        max_output_size: int | None = None,
        outcomes: type[E] | None = None,
        run_if: RunIf | None = None,
        max_active: int | None = None,
        max_active_per_run: int | None = None,
        memory: int | str | None = None,
        hard_memory_limit: bool | None = None,
        cleanup_timeout: timedelta | None = None,
        cleanup_retries: int | None = None,
        cleanup_retry_delay: timedelta | None = None,
        cleanup_anywhere: bool | None = None,
        uses: Sequence[object] | None = None,
        parcels: object = None,
        max_wait: timedelta | None = None,
    ) -> None:
        """Records the script task in the DAG being defined."""
        builder = _build.require_active("ScriptOperator")
        task_id = builder.qualified(task_id)
        reader = _script_reader(parcels, max_wait, task_id)
        add_script(
            builder,
            task_id,
            job,
            ScriptSettings(
                args=args,
                env=env,
                secrets=secrets,
                outcomes=outcomes,
                options=_build.TaskOptions(
                    retries,
                    retry_delay,
                    timeout,
                    queue,
                    max_output_size,
                    run_if=run_if,
                    max_active=max_active,
                    max_active_per_run=max_active_per_run,
                    memory=_build.memory_size(memory, f"task `{task_id}`"),
                    hard_memory_limit=hard_memory_limit,
                    cleanup_timeout=cleanup_timeout,
                    cleanup_retries=cleanup_retries,
                    cleanup_retry_delay=cleanup_retry_delay,
                    cleanup_anywhere=cleanup_anywhere,
                    uses=None if uses is None else tuple(uses),
                    max_wait=max_wait,
                    parcels=reader,
                    parcels_param=None if reader is None else "",
                ),
            ),
        )
        if reader is not None:
            reader.use(builder, f"step `{task_id}`", task_id)
        self._task_id = task_id
        self._dag = builder


_EXTENSION_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,63}")


class ExtensionTask[T = Json](Operator):
    """A task an extension runs (decision 510): a worker's plugin for ``name`` at ``version``.

    The building block of an extension package: its decorators or operators make one, with the
    payload its plugin reads. The task goes to ``queue`` like any other, where a worker with that
    plugin (``[extensions.<name>]``) runs it in a task slot, as its own process; a worker without
    it gives it back, and the master tries another (no try counted). The master warns, when it
    reads the DAG, if no connected worker offers the extension at that version.

    Args:
        task_id: The task's ID.
        name: The extension's name: 1 to 64 letters, digits, ``_`` and ``-``, starting with a
            letter.
        version: The version of the extension the payload is written for, matched exactly.
        payload: What the plugin is asked to do: any JSON value (at most 1 MiB), stored and sent
            as it is. It takes no references: give the plugin upstream data through its own
            channel, or read it in the plugin with the API.
        returns: The type of what the plugin returns, checked as a ``@task``'s return value
            (default ``Json``).
        retries: How many times a failed attempt is retried.
        retry_delay: The delay before each retry.
        timeout: The attempt's timeout.
        queue: The queue the task goes to: one served by workers with the plugin.
        max_output_size: The output size limit in bytes.
        run_if: When it runs, from its upstream edges (default ``RunIf.NONE_FAILED``).
        max_active: At most this many running at once, across all runs (``None``: no limit).
        memory: Its own memory budget (bytes or a size such as ``"2GiB"``), as ``@task``'s.
        hard_memory_limit: Also cap the plugin hard at ``memory``, as ``@task``'s.
        secrets: The secrets the plugin may read, as a ``@task``'s ``secrets=``.
        connections: The connections it may open, each the ``@connection`` function or its name.
        cleanup: Whether the plugin is run again after each attempt, whatever its end, with the
            handles the attempt registered (``extension_cleanup``).
        cleanup_timeout: How long one try of the cleanup may run.
        cleanup_retries: How many times a failed cleanup is retried (default 3).
        cleanup_retry_delay: The delay before each cleanup retry (default 30 seconds).
        cleanup_anywhere: Whether the cleanup may run on another worker when this one is lost.
        cleanup_handles: The handle types the attempt may register; default: any.
        uses: The resources it needs (decision 259).
        arguments: Its arguments by name (decision 538): constants, or upstream outputs
            (``a().rows``), which the worker resolves before giving them to the plugin as
            ``request.arguments``. Not secrets: the plugin reads those through ``secrets=``.
        argument_types: The types the arguments are checked against, by name, as a
            ``@task``'s parameters (``connect_plugin`` gives its function's); default: any.
        signature: A typed plugin's fingerprint (``connect_plugin`` gives it): the plugin
            serving the task refuses one that isn't its own.

    Raises:
        RuntimeError: Outside ``with Dag(...)``.
        TypeError: For a payload that isn't JSON, a ``cleanup_*`` option without
            ``cleanup=True``, or an argument not fitting its type.
        ValueError: For an invalid name or version.
    """

    def __init__(  # noqa: PLR0913 (the task's options, by keyword)
        self,
        task_id: str,
        *,
        name: str,
        version: str,
        payload: Json = None,
        returns: type[T] | None = None,
        retries: int | None = None,
        retry_delay: timedelta | None = None,
        timeout: timedelta | None = None,
        queue: str | None = None,
        max_output_size: int | None = None,
        run_if: RunIf | None = None,
        max_active: int | None = None,
        memory: int | str | None = None,
        hard_memory_limit: bool | None = None,
        secrets: SecretsArg = None,
        connections: ConnectionsArg = None,
        cleanup: bool = False,
        cleanup_timeout: timedelta | None = None,
        cleanup_retries: int | None = None,
        cleanup_retry_delay: timedelta | None = None,
        cleanup_anywhere: bool | None = None,
        cleanup_handles: Sequence[str] | None = None,
        uses: Sequence[object] | None = None,
        arguments: Mapping[str, object] | None = None,
        argument_types: Mapping[str, object] | None = None,
        signature: str | None = None,
    ) -> None:
        """Records the extension task in the DAG being defined."""
        builder = _build.require_active("ExtensionTask")
        task_id = builder.qualified(task_id)
        where = f"task `{task_id}`"
        if not isinstance(name, str) or not _EXTENSION_NAME.fullmatch(name) or "__" in name:
            raise ValueError(
                f"{where}: extension name {name!r} must be 1 to 64 letters, digits, `_` and `-`, "
                "starting with a letter, without `__`"
            )
        if name.lower() == "discover":
            raise ValueError(f"{where}: `discover` is a key of `[extensions]`, not a name")
        # The master's rule: 1 to 64 characters, none whitespace nor a control character.
        if (
            not isinstance(version, str)
            or not 0 < len(version) <= 64  # noqa: PLR2004 (the documented limit)
            or any(c.isspace() or unicodedata.category(c) == "Cc" for c in version)
        ):
            raise ValueError(
                f"{where}: version {version!r} must be 1 to 64 characters, without spaces"
            )
        try:
            json.dumps(payload, allow_nan=False)
        except (TypeError, ValueError) as error:
            raise TypeError(f"{where}: the payload must be JSON: {error}") from error
        if not cleanup and cleanup_handles is not None:
            raise TypeError(f"{where}: `cleanup_handles` without `cleanup=True`")
        handles = None if cleanup_handles is None else tuple(cleanup_handles)
        options = _build.TaskOptions(
            retries,
            retry_delay,
            timeout,
            queue,
            max_output_size,
            run_if=run_if,
            max_active=max_active,
            memory=_build.memory_size(memory, where),
            hard_memory_limit=hard_memory_limit,
            cleanup_timeout=cleanup_timeout,
            cleanup_retries=cleanup_retries,
            cleanup_retry_delay=cleanup_retry_delay,
            cleanup_anywhere=cleanup_anywhere,
            uses=None if uses is None else tuple(uses),
            secrets=_secrets.declared(secrets, where),
            connections=declared_connections(connections, where),
        )
        upstream: list[_build.Upstream] = []
        types = argument_types or {}
        values = {
            key: TaskFunction._argument(
                builder,
                (task_id, value),
                types.get(key, Any),
                f"{where}, argument `{key}`",
                upstream,
            )
            for key, value in (arguments or {}).items()
        }
        returned: object = Json if returns is None else returns
        # Its outcomes as a `@task`'s: the classes of a union it returns (decision 538).
        spec = from_return_type(returned, where)
        outcome_types = (
            {n: describe(c) for n, c in zip(spec.names, spec.classes, strict=True)}
            if spec.is_union
            else {}
        )
        builder.add_task(
            task_id,
            ExtensionKind(name, version, payload, values, signature),
            # An `Outcome` enum's member is its outcome, with no output: as a `@task`'s.
            describe(returned if spec.enum is DefaultOutcome else None),
            options,
            spec,
            outcome_types,
            cleanup=_build.CleanupWanted(handles=handles, extension=True) if cleanup else None,
        )
        for up, on in dict.fromkeys(upstream):
            builder.add_edge(up, task_id, EdgeKind.DATA, on)
        self._task_id = task_id
        self._dag = builder

    @property
    def output(self) -> T:
        """What the plugin returned: a reference, read by type checkers as its value."""
        return Output[T](self._task_id, dag=self._dag)  # type: ignore[return-value]


class EmptyOperator(Operator):
    """A task that does nothing; the master completes it without a worker.

    Args:
        task_id: The task's ID.
        uses: The resources it needs (decision 259).
        run_if: When it completes, from its upstream edges (default ``RunIf.NONE_FAILED``);
            a join of branches that must all succeed takes ``RunIf.ALL_SUCCEEDED``.

    Raises:
        RuntimeError: Outside ``with Dag(...)``.
    """

    def __init__(
        self,
        task_id: str,
        *,
        run_if: RunIf | None = None,
        uses: Sequence[object] | None = None,
    ) -> None:
        """Records the empty task in the DAG being defined."""
        builder = _build.require_active("EmptyOperator")
        task_id = builder.qualified(task_id)
        self._task_id = task_id
        self._dag = builder
        builder.add_task(
            task_id,
            EmptyKind(),
            ScalarType("none"),
            _build.TaskOptions(run_if=run_if, uses=None if uses is None else tuple(uses)),
        )

    @property
    def output(self) -> Done:
        """Its output (``None``): a reference, to order with ``>>``."""
        return Output[None](self._task_id, dag=self._dag)

    def on(self, *members: DefaultOutcome) -> Done:
        """Depends on it only for these outcomes (it has only ``SUCCESS``; see ``Output.on``).

        Args:
            *members: ``DefaultOutcome.SUCCESS``.

        Returns:
            The narrowed reference, to order with ``>>``.
        """
        return self._on(members)

    @property
    def outcome(self) -> DefaultOutcome:
        """Its outcome as data (always ``SUCCESS``), for a task taking ``DefaultOutcome``."""
        return self._outcome()  # type: ignore[return-value]
