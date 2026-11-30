"""Typed plugins (decision 538, DN48): a factory of extension tasks, typed by its interface.

An extension's interface declares its plugin with ``connect_plugin`` from a ``Protocol``: its
``call`` is the plugin's function, the channel first, then its arguments (a ``cleanup`` method
beside it declares its cleanup), signatures only. The factory a DAG calls makes an
``ExtensionTask`` whose arguments are the function's, constants or upstream outputs, its output
typed by its return annotation::

    class Submit(Protocol):
        async def call(self, channel: ExtensionChannel, rows: Rows, days: int = 1) -> Done: ...

    submit = connect_plugin(Submit, name="spark", versions=["1.0"])

    with Dag("etl"):
        report(submit(load(), days=3))

The extension's program implements it with a class of the same methods, checked against the
interface at its start::

    if __name__ == "__main__":
        raise SystemExit(serve_plugin(submit, implementation=Submitter()))
"""

import hashlib
import inspect
import json
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Concatenate, Protocol, TypedDict, Unpack, cast

import schedr_extension
from schedr_codec.annotations import label, type_hints, unwrap
from schedr_codec.codec import decode, encode
from schedr_codec.outcome import Outcome
from schedr_extension._typed import by_name, fingerprint, method_of

if TYPE_CHECKING:
    from datetime import timedelta

    from schedr._secrets import SecretsArg
    from schedr.connections import ConnectionsArg
    from schedr_extension import (
        ExtensionChannel,
        ExtensionRequest,
        Handle,
        MetricDeclaration,
        NotificationDeclaration,
        PanelDeclaration,
    )


class PluginOptions(TypedDict, total=False):
    """A typed plugin task's options: an ``ExtensionTask``'s, by keyword (see there)."""

    retries: int
    retry_delay: timedelta
    timeout: timedelta
    queue: str
    max_output_size: int
    max_active: int
    memory: int | str
    hard_memory_limit: bool
    secrets: SecretsArg
    connections: ConnectionsArg
    cleanup_timeout: timedelta
    cleanup_retries: int
    cleanup_retry_delay: timedelta
    cleanup_anywhere: bool
    uses: Sequence[object]


class PluginShape[**P, R](Protocol):
    """What a plugin's interface and its implementation have: ``call``, the plugin's function.

    A ``cleanup(self, channel, handles)`` beside it is its cleanup.
    """

    @property
    def call(self) -> Callable[Concatenate[ExtensionChannel, P], Awaitable[R]]:
        """The plugin's function: the worker's channel, then its arguments."""
        ...


class Plugin[**P, R]:
    """A factory of extension tasks typed by a plugin's interface: see :func:`connect_plugin`."""

    def __init__(
        self,
        shell: type,
        named: tuple[str, tuple[str, ...]],
        options: tuple[str | None, PluginOptions],
    ) -> None:
        """Binds it; :func:`connect_plugin` makes one.

        ``shell``'s ``call`` and ``cleanup`` are the contract ``serve_plugin``'s implementation
        is checked against.
        """
        self.shell = shell
        self.name, self.versions = named
        self.task_id, self.options = options
        what = f"plugin `{self.name}`'s interface `{shell.__qualname__}`"
        checked = _checked(shell, f"{what}'s `call`")
        if checked is None:
            msg = (
                f"{what} has no `call`: it is `async def call(self, channel: ExtensionChannel, "
                "...)`, the plugin's function"
            )
            raise TypeError(msg)
        self._signature, self.hints = checked
        self.cleanup_fingerprint = _check_cleanup(shell, f"{what}'s `cleanup`")
        self.fingerprint = _after_channel(self._signature, self.hints)

    @property
    def run_signature(self) -> inspect.Signature:
        """Its function's signature, the channel first."""
        return self._signature

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        """Records the extension task (inside a DAG): its arguments the function's.

        Type checkers read the call as the function's value (``R``), as a ``@task``'s: it
        passes to a task taking one, and narrows with ``.on(...)``.

        Raises:
            TypeError: For arguments the function doesn't take, or one not fitting its type.
        """
        # Here, not at the top: `schedr` imports this package, and a plugin's program never
        # builds a DAG (a cycle otherwise).
        from schedr.operators import ExtensionTask  # noqa: PLC0415

        bound = self._signature.bind(None, *args, **kwargs)
        arguments = dict(bound.arguments)
        arguments.pop(next(iter(self._signature.parameters)))
        task_id = self.task_id or _snake(self.shell.__name__)
        task = ExtensionTask[object](
            task_id,
            name=self.name,
            version=self.versions[-1],
            returns=cast("type[object]", self.hints["return"]),
            cleanup=self.cleanup_fingerprint is not None,
            arguments=arguments,
            argument_types=self.hints,
            signature=self.fingerprint,
            **self.options,
        )
        return cast("R", task.output)

    def override(
        self, *, task_id: str | None = None, **options: Unpack[PluginOptions]
    ) -> Plugin[P, R]:
        """The same factory with other options: ``submit.override(task_id="nightly")(...)``.

        Args:
            task_id: Its tasks' ID (default: its interface's name, in snake case).
            **options: An ``ExtensionTask``'s options.

        Returns:
            A factory with these over its own.
        """
        given: PluginOptions = {**self.options, **options}
        named = (self.name, self.versions)
        return Plugin(self.shell, named, (task_id or self.task_id, given))


def connect_plugin[**P, R](
    shell: Callable[..., PluginShape[P, R]],
    *,
    name: str,
    versions: Sequence[str],
) -> Plugin[P, R]:
    """A factory of extension tasks typed by the plugin's interface (decision 538, DN48).

    ``shell`` is a ``Protocol``, in the extension's interface, what a DAG imports: its
    ``call`` is the plugin's function, ``async``, the worker's channel first, then its
    arguments, each annotated; a ``cleanup(self, channel, handles)`` method declares its cleanup.
    Signatures only, ``...`` for bodies. The function's arguments are what a task made by the
    factory takes, constants or upstream outputs, encoded as a ``@task``'s; its return annotation
    types the task's output (an outcome union or an ``Outcome`` enum routes with ``.on(...)``). A
    task is written for the newest of ``versions`` (an extension task's version is matched
    exactly, decision 527), its ID the interface's name in snake case unless ``.override`` gives
    one. The program implements it: ``serve_plugin(factory, implementation=...)``.

    Args:
        shell: The plugin's interface.
        name: The extension's name.
        versions: The versions the plugin serves, oldest first.

    Returns:
        The factory: call it in a DAG as a ``@task``.

    Raises:
        TypeError: For a ``shell`` that isn't a class, a ``call`` missing, not ``async``,
            not taking the channel first or with a parameter not annotated; a ``cleanup`` not of
            its form.
        ValueError: For no versions.
    """
    # A callable, not `type[...]`: mypy refuses a Protocol class there (`type-abstract`).
    if not isinstance(shell, type):
        msg = f"connect_plugin takes a class (a `Protocol` with `call`), got {shell!r}"
        raise TypeError(msg)
    if not versions:
        raise ValueError(f"plugin `{name}`: give the versions it serves (`versions=`)")
    return Plugin(shell, (name, tuple(versions)), (None, {}))


def _snake(name: str) -> str:
    """``SparkSubmit`` as ``spark_submit``: a task ID from a class's name."""
    return "".join(f"_{c.lower()}" if c.isupper() else c for c in name).lstrip("_")


def serve_plugin[**P, R](
    plugin: Plugin[P, R],
    *,
    implementation: PluginShape[P, R],
    metrics: Sequence[MetricDeclaration] | Sequence[Mapping[str, object]] = (),
    panels: Sequence[PanelDeclaration] | Sequence[Mapping[str, object]] = (),
    notifications: Sequence[NotificationDeclaration] | Sequence[Mapping[str, object]] = (),
    argv: Sequence[str] | None = None,
    environ: Mapping[str, str] | None = None,
) -> int:
    """Runs ``implementation`` as the plugin ``plugin`` declares (decision note 48).

    ``implementation`` has the interface's methods: ``call``, and ``cleanup`` exactly when the
    interface has one, checked at its start (their fingerprints); the worker's request is decoded
    by the annotations, the result encoded, its outcome named::

        raise SystemExit(serve_plugin(tally, implementation=Reporter()))

    Args:
        plugin: What ``connect_plugin`` made.
        implementation: The plugin's object.
        metrics: Its metrics' declarations, as ``main``'s.
        panels: Its page's panels, as ``main``'s.
        notifications: Its notification events, as ``main``'s.
        argv: The arguments (``sys.argv[1:]`` by default).
        environ: The environment (``os.environ`` by default).

    Returns:
        ``main``'s exit code; 2 when the implementation doesn't fit the interface.
    """
    try:
        _fits(plugin, implementation)
    except TypeError as e:
        print(e, file=sys.stderr)
        return 2
    run = _typed_run(plugin, cast("Callable[..., Awaitable[object]]", implementation.call))
    # `_fits` checked it is there, `async` and of its form, exactly when the interface has one.
    typed_cleanup = (
        None
        if plugin.cleanup_fingerprint is None
        else _typed_cleanup(
            cast(
                "Callable[[ExtensionChannel, Sequence[Handle]], Awaitable[object]]",
                getattr(implementation, "cleanup"),  # noqa: B009 (not on PluginShape)
            )
        )
    )
    return schedr_extension.main(
        run,
        name=plugin.name,
        versions=plugin.versions,
        cleanup=typed_cleanup,
        argv=argv,
        environ=environ,
        signature=plugin.fingerprint,
        metrics=metrics,
        panels=panels,
        notifications=notifications,
    )


def _fits[**P, R](plugin: Plugin[P, R], implementation: object) -> None:
    """``implementation`` has what ``plugin``'s interface declares, of its fingerprints.

    ``call``, and ``cleanup`` exactly when the interface has one.

    Raises:
        TypeError: For a method missing or another signature or types, or a cleanup the
            interface doesn't declare, naming both sides.
    """
    cls = type(implementation)
    where = f"plugin `{plugin.name}`'s implementation `{cls.__qualname__}`"
    checked = _checked(cls, f"{where}'s `call`")
    if checked is None:
        msg = f"{where} has no `call`: its interface's is `async def call{plugin.run_signature}`"
        raise TypeError(msg)
    signature, hints = checked
    given = _after_channel(signature, hints)
    if given != plugin.fingerprint:
        msg = (
            f"{where} doesn't fit its interface: `call` is {plugin.run_signature} there "
            f"({plugin.fingerprint}), {signature} here ({given})"
        )
        raise TypeError(msg)
    found = _check_cleanup(cls, f"{where}'s `cleanup`")
    if plugin.cleanup_fingerprint is None:
        if found is not None:
            msg = f"{where} has a `cleanup` its interface doesn't declare: drop it, or declare it"
            raise TypeError(msg)
        return
    if found is None:
        msg = f"{where} has no `cleanup`: its interface declares one"
        raise TypeError(msg)
    if found != plugin.cleanup_fingerprint:
        msg = (
            f"{where}'s `cleanup` doesn't fit its interface's "
            f"({plugin.cleanup_fingerprint} there, {found} here)"
        )
        raise TypeError(msg)


def _after_channel(signature: inspect.Signature, hints: Mapping[str, object]) -> str:
    """The fingerprint of a plugin's function or cleanup, its channel aside."""
    after = list(signature.parameters.values())[1:]
    return fingerprint(signature.replace(parameters=after), hints)


def _typed_run[**P, R](
    plugin: Plugin[P, R], implementation: Callable[..., Awaitable[object]]
) -> Callable[[ExtensionRequest, ExtensionChannel], Awaitable[object]]:
    """``main``'s run for ``plugin``: arguments decoded, output encoded, outcome named."""

    async def run(request: ExtensionRequest, channel: ExtensionChannel) -> object:
        written = request.raw.get("task")
        given = written.get("signature") if isinstance(written, Mapping) else None
        if given is not None and given != plugin.fingerprint:
            msg = (
                f"task `{request.task_id}` was written for plugin `{plugin.name}` "
                f"{request.version} with the signature {given}, this plugin's is "
                f"{plugin.fingerprint}: parse the DAG against the same version of it"
            )
            raise TypeError(msg)
        arguments = {
            key: decode(value, plugin.hints.get(key, object), key)
            for key, value in request.arguments.items()
        }
        # By name, decoded from the request: its signature, not `P`, checks them at the call.
        run = implementation
        args, kwargs = by_name(
            plugin.run_signature.replace(
                parameters=list(plugin.run_signature.parameters.values())[1:]
            ),
            arguments,
        )
        result = await run(channel, *args, **kwargs)
        annotation = unwrap(plugin.hints["return"])
        # As a `@task`'s (agy's review of M5.3j): an `Outcome` member is its outcome, no output.
        if isinstance(annotation, type) and issubclass(annotation, Outcome):
            return Outcomed(encode(result, annotation), None)
        return Outcomed(_outcome(request, result), encode(result, annotation))

    return run


def _typed_cleanup(
    cleanup: Callable[[ExtensionChannel, Sequence[Handle]], Awaitable[object]],
) -> Callable[[ExtensionRequest, ExtensionChannel], Awaitable[object]]:
    """``main``'s cleanup: the handles given."""

    async def run(request: ExtensionRequest, channel: ExtensionChannel) -> object:
        await cleanup(channel, request.handles)
        return None

    return run


class Outcomed:
    """A typed plugin's output with the outcome it stands for (a class of an outcome union)."""

    __slots__ = ("outcome", "output")

    def __init__(self, outcome: str, output: object) -> None:
        """Keeps both."""
        self.outcome = outcome
        self.output = output


def _outcome(request: ExtensionRequest, result: object) -> str:
    """The outcome ``result`` stands for.

    Its class's name (``None``'s) when its task declares outcomes (a union it returns), as a
    ``@task``'s; ``SUCCESS`` when it declares none.

    Raises:
        TypeError: For a class that isn't one of the outcomes declared.
    """
    written = request.raw.get("task")
    declared = written.get("outcomes") if isinstance(written, Mapping) else None
    named = "None" if result is None else type(result).__name__
    outcomes = declared if isinstance(declared, list) else []
    names = [str(o.get("name")) for o in outcomes if isinstance(o, Mapping)]
    if not names or names == ["SUCCESS"]:
        return "SUCCESS"
    if named not in names:
        msg = f"it returned a `{named}`, not one of its outcomes ({', '.join(names)})"
        raise TypeError(msg)
    return named


def _checked(cls: type, where: str) -> tuple[inspect.Signature, dict[str, object]] | None:
    """``cls``'s ``call`` checked as a typed plugin's function; ``None`` when it has none.

    Returns:
        Its signature without ``self``, and its annotations.
    """
    found = method_of(cls, "call", where)
    if found is None:
        return None
    function, signature = found
    if not inspect.iscoroutinefunction(function):
        raise TypeError(f"{where} isn't `async`: a plugin's function is `async def`")
    parameters = list(signature.parameters.values())
    if not parameters or parameters[0].kind not in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    ):
        raise TypeError(f"{where} takes the worker's channel first (`channel: ExtensionChannel`)")
    hints = type_hints(function, where)
    for parameter in parameters[1:]:
        if parameter.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            raise TypeError(f"{where} takes `*{parameter.name}`: name each argument")
        if parameter.name not in hints:
            raise TypeError(f"{where}: parameter `{parameter.name}` has no annotation")
    if "return" not in hints:
        raise TypeError(f"{where} has no return annotation: it types the task's output")
    hints.pop("self", None)
    hints.pop(parameters[0].name, None)
    return signature, hints


def _check_cleanup(cls: type, where: str) -> str | None:
    """``cls``'s ``cleanup``: ``async``, given the channel and the handles; ``None`` when none.

    Returns:
        Its fingerprint, the channel aside.

    Raises:
        TypeError: For one that isn't so, when the factory is made, not at its first cleanup.
    """
    found = method_of(cls, "cleanup", where)
    if found is None:
        return None
    function, signature = found
    if not inspect.iscoroutinefunction(function):
        raise TypeError(f"{where} isn't `async`: it is `async def cleanup(self, channel, handles)`")
    try:
        signature.bind(None, ())
    except TypeError as e:
        raise TypeError(f"{where} takes the channel and the handles: {e}") from None
    # Its form is fixed (the channel, the handles): their names and types' labels tell a stub
    # and its implementation apart, as the handles' types change.
    hints = type_hints(function, where)
    shape = [
        [name, label(hints[name]) if name in hints else ""]
        for name in list(signature.parameters)[1:]
    ]
    return hashlib.sha256(json.dumps(shape).encode()).hexdigest()[:16]
