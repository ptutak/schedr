"""Typed plugins (decision 538): a factory of extension tasks, typed by the plugin's function.

``create_plugin`` makes the factory, ``serve_plugin`` runs that function as the plugin.

In the DAG, the factory makes an ``ExtensionTask`` whose arguments are its function's, constants
or upstream outputs, its output typed by the function's return annotation::

    submit = create_plugin(run, name="spark", versions=["1.0"])

    with Dag("etl"):
        job = submit(load(), days=3)
        report(job)

In the plugin's program, the worker's request is decoded by the same annotations::

    if __name__ == "__main__":
        raise SystemExit(serve_plugin(submit))
"""

import hashlib
import inspect
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Concatenate, TypedDict, Unpack, cast

import schedr_extension
from schedr_codec.annotations import label, type_hints, unwrap
from schedr_codec.codec import decode, encode
from schedr_codec.outcome import Outcome
from schedr_extension._typed import by_name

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


type Cleanup = Callable[["ExtensionChannel", Sequence["Handle"]], Awaitable[object]]
"""A typed plugin's cleanup: given the handles its attempt registered, in order."""


class Plugin[**P, R]:
    """A factory of extension tasks typed by a plugin's function: see :func:`create_plugin`."""

    def __init__(
        self,
        run: Callable[Concatenate[ExtensionChannel, P], Awaitable[R]],
        cleanup: Cleanup | None,
        named: tuple[str, tuple[str, ...]],
        options: tuple[str | None, PluginOptions],
    ) -> None:
        """Binds it; :func:`create_plugin` makes one."""
        self.run = run
        self.cleanup = cleanup
        self.name, self.versions = named
        self.task_id, self.options = options
        where = f"plugin `{self.name}`'s function `{getattr(run, '__name__', run)}`"
        self._signature, self.hints = _checked(run, where)
        if cleanup is not None:
            _check_cleanup(cleanup, f"plugin `{self.name}`'s cleanup")
        self.fingerprint = _fingerprint(self._signature, self.hints)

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
        named = getattr(self.run, "__name__", None)
        task_id = self.task_id or (named if isinstance(named, str) else self.name)
        task = ExtensionTask[object](
            task_id,
            name=self.name,
            version=self.versions[-1],
            returns=cast("type[object]", self.hints["return"]),
            cleanup=self.cleanup is not None,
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
            task_id: Its tasks' ID (default: the function's name).
            **options: An ``ExtensionTask``'s options.

        Returns:
            A factory with these over its own.
        """
        given: PluginOptions = {**self.options, **options}
        named = (self.name, self.versions)
        return Plugin(self.run, self.cleanup, named, (task_id or self.task_id, given))


def create_plugin[**P, R](
    run: Callable[Concatenate[ExtensionChannel, P], Awaitable[R]],
    cleanup: Cleanup | None = None,
    *,
    name: str,
    versions: Sequence[str],
) -> Plugin[P, R]:
    """A factory of extension tasks typed by the plugin's function (decision 538).

    ``run`` is an ``async`` function given the worker's channel first, then its arguments, each
    annotated: they are what a task made by the factory takes, constants or upstream outputs,
    encoded as a ``@task``'s; its return annotation types the task's output (an outcome union
    routes with ``.on(...)``). A task is written for the newest of ``versions`` (an extension
    task's version is matched exactly, decision 527).

    Args:
        run: The plugin's function.
        cleanup: Called after each attempt, whatever its end, with the handles it registered;
            ``None``: no cleanup.
        name: The extension's name.
        versions: The versions the plugin serves, oldest first.

    Returns:
        The factory: call it in a DAG as a ``@task``; ``serve_plugin`` runs it as the plugin.

    Raises:
        TypeError: For a function that isn't ``async``, whose first parameter isn't the channel,
            or a parameter without an annotation.
        ValueError: For no versions.
    """
    if not versions:
        raise ValueError(f"plugin `{name}`: give the versions it serves (`versions=`)")
    return Plugin(run, cleanup, (name, tuple(versions)), (None, {}))


def serve_plugin[**P, R](
    plugin: Plugin[P, R],
    *,
    metrics: Sequence[MetricDeclaration] | Sequence[Mapping[str, object]] = (),
    panels: Sequence[PanelDeclaration] | Sequence[Mapping[str, object]] = (),
    notifications: Sequence[NotificationDeclaration] | Sequence[Mapping[str, object]] = (),
    argv: Sequence[str] | None = None,
    environ: Mapping[str, str] | None = None,
) -> int:
    """Runs a typed plugin: ``main`` with its function, the request decoded by its annotations.

    Args:
        plugin: What ``create_plugin`` made.
        argv: The arguments (``sys.argv[1:]`` by default).
        environ: The environment (``os.environ`` by default).
        metrics: Its metrics' declarations, as ``main``'s.
        panels: Its page's panels, as ``main``'s.
        notifications: Its notification events, as ``main``'s.

    Returns:
        ``main``'s exit code.
    """
    run = _typed_run(plugin)
    cleanup = None if plugin.cleanup is None else _typed_cleanup(plugin.cleanup)
    return schedr_extension.main(
        run,
        name=plugin.name,
        versions=plugin.versions,
        cleanup=cleanup,
        argv=argv,
        environ=environ,
        signature=plugin.fingerprint,
        metrics=metrics,
        panels=panels,
        notifications=notifications,
    )


def _typed_run[**P, R](
    plugin: Plugin[P, R],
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
        run = cast("Callable[..., Awaitable[R]]", plugin.run)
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
    cleanup: Cleanup,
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


def _checked(run: Callable[..., object], where: str) -> tuple[inspect.Signature, dict[str, object]]:
    """``run``'s signature and annotations, checked as a typed plugin's function."""
    if not inspect.iscoroutinefunction(run):
        raise TypeError(f"{where} isn't `async`: a plugin's function is `async def`")
    signature = inspect.signature(run)
    parameters = list(signature.parameters.values())
    if not parameters or parameters[0].kind not in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    ):
        raise TypeError(f"{where} takes the worker's channel first (`channel: ExtensionChannel`)")
    hints = type_hints(run, where)
    for parameter in parameters[1:]:
        if parameter.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            raise TypeError(f"{where} takes `*{parameter.name}`: name each argument")
        if parameter.name not in hints:
            raise TypeError(f"{where}: parameter `{parameter.name}` has no annotation")
    if "return" not in hints:
        raise TypeError(f"{where} has no return annotation: it types the task's output")
    hints.pop(parameters[0].name, None)
    return signature, hints


def _check_cleanup(cleanup: object, where: str) -> None:
    """A typed plugin's cleanup: ``async``, given the channel and the handles.

    Raises:
        TypeError: For one that isn't so, at the DAG's load, not at its first cleanup.
    """
    if not inspect.iscoroutinefunction(cleanup):
        raise TypeError(f"{where} isn't `async`: it is `async def cleanup(channel, handles)`")
    try:
        inspect.signature(cleanup).bind(None, ())
    except TypeError as e:
        raise TypeError(f"{where} takes the channel and the handles: {e}") from None


def _fingerprint(signature: inspect.Signature, hints: Mapping[str, object]) -> str:
    """A short hash of the arguments and output a plugin's function takes and gives.

    The same on both sides: a DAG's task and the plugin serving it.
    """
    parameters = list(signature.parameters.values())[1:]
    shape = {
        "parameters": [
            [p.name, label(hints[p.name]), p.default is not inspect.Parameter.empty]
            for p in parameters
        ],
        "returns": label(hints["return"]),
    }
    return hashlib.sha256(json.dumps(shape, sort_keys=True).encode()).hexdigest()[:16]
