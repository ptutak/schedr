"""Typed services: a service class's methods called as typed functions (decisions 537, 539).

``create_service`` checks a service class and returns it as a proxy, typed as the class itself:
each public method, all ``async``, called from a task, a sensor or a trigger, encodes its
arguments as a task's values are encoded (``schedr_codec``), calls the service through the caller
schedr's runner installs there, and decodes the answer by the method's return annotation.
``serve_service`` runs the service behind such a proxy; ``connect_service`` makes the same proxy
from a ``Protocol`` of signatures alone, for a service in another language.
"""

import contextvars
import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Protocol, cast

from schedr_codec.annotations import TypeModelError, type_hints
from schedr_codec.codec import decode, encode
from schedr_codec.output import CodecError
from schedr_extension._service import ServiceAttempt, ServiceContext, ServiceError, serve

__all__ = [
    "ServiceCaller",
    "ServiceHooks",
    "ServiceProxy",
    "at_version",
    "connect_service",
    "create_service",
    "install_caller",
    "serve_service",
]

HOOKS: Final[Mapping[str, int]] = {
    "start": 1,
    "on_closed": 1,
    "stop": 0,
    "on_drained": 0,
    "on_resumed": 0,
}
"""The hooks the worker calls, and how many arguments each takes besides ``self``."""


class ServiceHooks(Protocol):
    """What a service class must have (decision 537): ``on_closed``.

    It is the one hook whose absence is a bug when the service keeps something per caller.
    ``start(context)``, ``stop()``, ``on_drained()`` and ``on_resumed()`` may be defined too,
    each checked when the service is made.
    """

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        """A caller's connection closed: its attempt, sensor or trigger ended."""
        ...


class ServiceCaller(Protocol):
    """How a proxy's calls reach the service.

    Installed by schedr's runner in a task, a sensor or a trigger; the agent forwards them
    (decision 536).
    """

    async def __call__(
        self, extension: str, versions: tuple[str, ...], method: str, args: dict[str, object]
    ) -> object:
        """Calls ``method`` of ``extension``'s service with ``args``, its answer.

        At the last of ``versions`` (the caller's, oldest first) the service serves: the task
        was placed on a worker serving one of them (decision 537).

        Raises:
            ServiceError: The call failed, or the service can't be reached.
        """
        ...


_installed: contextvars.ContextVar[ServiceCaller | None] = contextvars.ContextVar(
    "schedr_service_caller", default=None
)
"""The caller of the running task, sensor or trigger: one per context, so each watcher of a
watcher host calls through its own channel."""


def install_caller(caller: ServiceCaller | None) -> None:
    """Installs ``caller`` as how proxies in this context call services, or removes it.

    Args:
        caller: The runner's caller for this task, sensor or trigger; ``None`` removes it.
    """
    _installed.set(caller)


@dataclass(frozen=True)
class _Method:
    """A service method's signature, its ``self`` left out, and its resolved annotations."""

    signature: inspect.Signature
    hints: Mapping[str, object]


class ServiceProxy:
    """A service, as its callers see it: its methods typed, called through the agent."""

    __slots__ = ("_extension", "_implementation", "_methods", "_versions")

    def __init__(
        self,
        names: tuple[str, Sequence[str]],
        methods: Mapping[str, _Method],
        implementation: object | None,
    ) -> None:
        """A proxy of the extension and versions in ``names``.

        Args:
            names: The extension, and the versions it serves or a caller may call, oldest
                first.
            methods: Its methods by name.
            implementation: The service object behind it; none for a shell
                (``connect_service``).
        """
        extension, versions = names
        # Private, every one: a public name would shadow a service's method of that name
        # (agy's review of M5.3j); read through `extension_of` and `versions_of`.
        self._extension = extension
        self._versions = tuple(versions)
        self._methods = dict(methods)
        self._implementation = implementation

    def __repr__(self) -> str:
        """Its extension and versions."""
        return f"<service {self._extension} {', '.join(self._versions)}>"

    def __getattr__(self, name: str) -> Callable[..., Awaitable[object]]:
        """Its method ``name``, as a function calling the service.

        Raises:
            AttributeError: For a hook (the worker's to call) or a name it hasn't.
        """
        if name in HOOKS:
            msg = (
                f"`{name}` is a hook of the {self._extension} service: the worker calls it, "
                "a caller can't"
            )
            raise AttributeError(msg)
        method = self._methods.get(name)
        if method is None:
            msg = f"the {self._extension} service has no method `{name}`"
            raise AttributeError(msg)
        return _calling(self, name, method)


def by_name(
    signature: inspect.Signature, values: Mapping[str, object]
) -> tuple[list[object], dict[str, object]]:
    """How to call a function of ``signature`` with ``values``, which come by name.

    The JSON form gives arguments by name: its positional-only parameters go by position, in
    order, the rest by name.

    Args:
        signature: The function's, without what the caller passes first.
        values: The arguments by parameter name.

    Returns:
        ``(args, kwargs)``.
    """
    args: list[object] = []
    kwargs = dict(values)
    for parameter in signature.parameters.values():
        if parameter.kind is not inspect.Parameter.POSITIONAL_ONLY:
            break
        if parameter.name not in kwargs:
            break  # its default, and the next positional-only one's too
        args.append(kwargs.pop(parameter.name))
    return args, kwargs


def extension_of(proxy: ServiceProxy) -> str:
    """The extension whose service ``proxy`` calls."""
    return proxy._extension


def versions_of(proxy: ServiceProxy) -> tuple[str, ...]:
    """The versions ``proxy`` may call, oldest first."""
    return proxy._versions


def methods_of(proxy: ServiceProxy) -> Mapping[str, _Method]:
    """``proxy``'s methods' signatures and annotations, by name (for their schemas)."""
    return proxy._methods


def _calling(proxy: ServiceProxy, name: str, method: _Method) -> Callable[..., Awaitable[object]]:
    """``proxy``'s method ``name``: its arguments encoded, the call made, its answer decoded."""

    async def call(*args: object, **kwargs: object) -> object:
        try:
            bound = method.signature.bind(*args, **kwargs)
        except TypeError as e:
            msg = f"{extension_of(proxy)}.{name}: {e}"
            raise TypeError(msg) from e
        bound.apply_defaults()
        encoded = {
            parameter: encode(value, method.hints[parameter], at=parameter)
            for parameter, value in bound.arguments.items()
        }
        caller = _installed.get()
        if caller is None:
            msg = (
                f"{extension_of(proxy)}.{name} was called outside a task, a sensor or a trigger: "
                "a service is called from one running on a worker"
            )
            raise ServiceError(msg)
        answer = await caller(extension_of(proxy), versions_of(proxy), name, encoded)
        return decode(answer, method.hints["return"], at="")

    call.__name__ = name
    call.__qualname__ = f"{extension_of(proxy)}.{name}"
    return call


def _methods(cls: type, what: str) -> dict[str, _Method]:
    """``cls``'s public methods that aren't hooks, each checked.

    Each is ``async``, every parameter and the return annotated, no ``*args`` or ``**kwargs``
    (arguments go by name).

    Raises:
        TypeError: For the first that isn't so, naming it.
    """
    found: dict[str, _Method] = {}
    for name, function in inspect.getmembers(cls, inspect.isfunction):
        if name.startswith("_") or name in HOOKS:
            continue
        where = f"`{what}.{name}`"
        if not inspect.iscoroutinefunction(function):
            msg = f"{where} isn't `async`: a service's methods are `async def`"
            raise TypeError(msg)
        signature = inspect.signature(function)
        parameters = list(signature.parameters.values())[1:]
        try:
            hints = type_hints(function, where)
        except TypeModelError as e:
            raise TypeError(str(e)) from e
        for parameter in parameters:
            if parameter.kind in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD):
                msg = f"{where} takes `*{parameter.name}`: a service's arguments go by name"
                raise TypeError(msg)
            if parameter.name not in hints:
                msg = f"{where}'s parameter `{parameter.name}` has no annotation"
                raise TypeError(msg)
        if "return" not in hints:
            msg = f"{where} has no return annotation (`-> None` for none)"
            raise TypeError(msg)
        found[name] = _Method(signature.replace(parameters=parameters), hints)
    if not found:
        msg = f"`{what}` has no public `async` method for its callers"
        raise TypeError(msg)
    return found


def _check_hooks(cls: type, what: str) -> None:
    """``on_closed`` is defined, and every hook defined is ``async`` with its arguments.

    Raises:
        TypeError: For the first that isn't so, naming it and what it should be.
    """
    for name, arguments in HOOKS.items():
        hook = getattr(cls, name, None)
        if hook is None:
            if name == "on_closed":
                msg = (
                    f"`{what}` has no `on_closed(self, attempt)`: define it, if only as `pass`, "
                    "to free what the service keeps for a caller that ended"
                )
                raise TypeError(msg)
            continue
        shown = f"`async def {name}(self{', context' if name == 'start' else ''}"
        shown += f"{', attempt' if name == 'on_closed' else ''})`"
        if not inspect.iscoroutinefunction(hook):
            msg = f"`{what}.{name}` isn't `async`: it is {shown}"
            raise TypeError(msg)
        if len(inspect.signature(hook).parameters) != arguments + 1:
            msg = f"`{what}.{name}` takes the wrong arguments: it is {shown}"
            raise TypeError(msg)


def _names(name: str, versions: Sequence[str]) -> tuple[str, Sequence[str]]:
    if not versions:
        msg = f"the {name} service serves no version: give `versions=`"
        raise ValueError(msg)
    return name, versions


def create_service[S: ServiceHooks](service: S, *, name: str, versions: Sequence[str]) -> S:
    """``service`` as its callers see it: typed as its own class, its calls made to the service.

    In a module a DAG's tasks import (its interface: the types and this), apart from the
    service's own dependencies where it can be::

        service = create_service(MyService(), name="spark", versions=["1.0"])

        if __name__ == "__main__":
            raise SystemExit(serve_service(service))

    Args:
        service: The service object: its public ``async`` methods are what callers call.
        name: The extension.
        versions: The versions it serves, oldest first. A caller may call any of them: placed
            on a worker serving one, it calls the last it serves there (a rolling upgrade
            runs on both); ``at_version`` pins one.

    Returns:
        The proxy, typed as the service's class.

    Raises:
        TypeError: When the class isn't a service's (a method not ``async``, an annotation
            missing, ``on_closed`` missing, a hook of the wrong form), naming what.
        ValueError: With no version.
    """
    cls = type(service)
    what = cls.__qualname__
    _check_hooks(cls, what)
    proxy = ServiceProxy(_names(name, versions), _methods(cls, what), service)
    # The proxy stands in for the class: its methods, typed as the class's (decision 537); the
    # type checker can't see that a proxy has them, so through `object`.
    return cast("S", cast("object", proxy))


def connect_service[S](shell: Callable[..., S], *, name: str, versions: Sequence[str]) -> S:
    """A service in another language as its callers see it, from ``shell`` (decision 539).

    ``shell`` is a ``Protocol`` (or any class) with its methods' signatures and types, no bodies.

    Args:
        shell: Its methods, ``async``, typed.
        name: The extension.
        versions: The versions its signatures fit, oldest first: as ``create_service``'s.

    Returns:
        The proxy, typed as ``shell``.

    Raises:
        TypeError: For a ``shell`` that isn't a class, or a method that isn't ``async`` or lacks
            an annotation, naming it.
        ValueError: With no version.
    """
    # A callable, not `type[S]`: mypy refuses a Protocol class there (`type-abstract`).
    if not isinstance(shell, type):
        msg = f"connect_service takes a class (a `Protocol` of its methods), got {shell!r}"
        raise TypeError(msg)
    what = shell.__qualname__
    proxy = ServiceProxy(_names(name, versions), _methods(shell, what), None)
    # The proxy stands in for the shell's methods (decision 539).
    return cast("S", proxy)


def at_version[S](service: S, version: str) -> S:
    """``service`` pinned to ``version``: its callers placed only where its service serves it.

    For a task that needs one version; without it, a caller may call any version ``service``
    lists (decision 537). Pin it where its DAG sees the pin: bound once outside the task
    (``spark_1 = at_version(spark, "1.0")``, then ``await spark_1.submit(...)``), or named in
    ``uses=[at_version(spark, "1.0")]``. A pin made inside the task's body is found as the
    proxy it pins, at all its versions: placed on a worker serving another, the call is refused.

    Args:
        service: A ``create_service`` or ``connect_service`` proxy.
        version: One of its versions.

    Returns:
        The proxy, pinned, typed as ``service``.

    Raises:
        TypeError: When ``service`` isn't a proxy.
        ValueError: When ``version`` isn't one it lists.
    """
    if not isinstance(service, ServiceProxy):
        msg = "at_version pins what create_service or connect_service returned"
        raise TypeError(msg)
    if version not in versions_of(service):
        listed = ", ".join(versions_of(service))
        msg = f"the {extension_of(service)} service lists {listed}, not {version}"
        raise ValueError(msg)
    pinned = ServiceProxy((extension_of(service), [version]), methods_of(service), None)
    # The same calls, one version (decision 537); typed as what it pins.
    return cast("S", pinned)


def _on_call(
    proxy: ServiceProxy, implementation: object
) -> Callable[[ServiceAttempt, str, object], Awaitable[object]]:
    """The handler of ``proxy``'s calls.

    Arguments are decoded by the implementation's annotations, its method called, its result
    encoded.
    """

    async def on_call(_attempt: ServiceAttempt, method: str, args: object) -> object:
        found = methods_of(proxy).get(method)
        if found is None:
            msg = f"the {extension_of(proxy)} service has no method `{method}`"
            raise ValueError(msg)
        if not isinstance(args, dict):
            msg = f"{extension_of(proxy)}.{method}: its arguments aren't an object by name"
            raise CodecError("", msg)
        given = cast("dict[str, object]", args)
        unknown = set(given) - set(found.signature.parameters)
        if unknown:
            msg = f"{extension_of(proxy)}.{method} has no parameter {', '.join(sorted(unknown))}"
            raise CodecError("", msg)
        decoded = {
            parameter: decode(value, found.hints[parameter], at=parameter)
            for parameter, value in given.items()
        }
        function = cast("Callable[..., Awaitable[object]]", getattr(implementation, method))
        args, kwargs = by_name(found.signature, decoded)
        result = await function(*args, **kwargs)
        return encode(result, found.hints["return"], at="")

    return on_call


def serve_service(service: object, *, environ: Mapping[str, str] | None = None) -> int:
    """Runs the service behind ``service`` (a ``create_service`` proxy) until the worker stops it.

    Args:
        service: What ``create_service`` returned.
        environ: The environment (``os.environ`` by default).

    Returns:
        The exit code, as ``serve``'s.

    Raises:
        TypeError: When ``service`` isn't a ``create_service`` proxy (a ``connect_service``
            shell has nothing to serve).
    """
    if not isinstance(service, ServiceProxy) or service._implementation is None:
        msg = (
            "serve_service runs what create_service returned; a connect_service shell has no "
            "implementation to serve"
        )
        raise TypeError(msg)
    implementation = service._implementation
    hooks = {name: getattr(implementation, name, None) for name in HOOKS if name != "on_closed"}
    # Checked by create_service: it has `on_closed`.
    on_closed = cast("ServiceHooks", implementation).on_closed
    return serve(
        _on_call(service, implementation),
        name=extension_of(service),
        versions=versions_of(service),
        start=cast("Callable[[ServiceContext], Awaitable[None]] | None", hooks["start"]),
        on_closed=on_closed,
        stop=cast("Callable[[], Awaitable[None]] | None", hooks["stop"]),
        on_drained=cast("Callable[[], Awaitable[None]] | None", hooks["on_drained"]),
        on_resumed=cast("Callable[[], Awaitable[None]] | None", hooks["on_resumed"]),
        environ=environ,
        methods=tuple(methods_of(service)),
    )
