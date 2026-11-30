"""Typed services: a service's methods called as typed functions (decisions 537, 539, DN48).

An extension's interface declares its service with ``connect_service`` from a ``Protocol`` of its
methods' signatures, no bodies: the proxy, typed as the ``Protocol``, is what a task, a sensor or
a trigger calls. Each call encodes its arguments as a task's values are encoded
(``schedr_codec``), goes through the caller schedr's runner installs there with its method's
fingerprint, and decodes the answer by the method's return annotation. The extension's program
serves it with ``serve_service(proxy, implementation=...)``, checked against the interface at its
start; a service in another language serves the same proxy's calls over the protocol.
"""

import contextvars
import hashlib
import inspect
import json
import sys
import weakref
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Protocol, cast

from schedr_codec.annotations import TypeModelError, type_hints
from schedr_codec.codec import decode, encode
from schedr_codec.output import CodecError
from schedr_codec.schema import arguments_schema
from schedr_extension._service import ServiceAttempt, ServiceContext, ServiceError, serve

__all__ = [
    "ServiceCaller",
    "ServiceHooks",
    "ServiceProxy",
    "at_version",
    "connect_service",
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
        self,
        extension: str,
        versions: tuple[str, ...],
        method: str,
        args: dict[str, object],
        signature: str,
    ) -> object:
        """Calls ``method`` of ``extension``'s service with ``args``, its answer.

        At the last of ``versions`` (the caller's, oldest first) the service serves: the task
        was placed on a worker serving one of them (decision 537). ``signature`` is the
        method's fingerprint in the caller's interface: refused where the service's differs
        (decision note 48).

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
    """A service method's signature (its ``self`` left out), annotations and fingerprint."""

    signature: inspect.Signature
    hints: Mapping[str, object]
    fingerprint: str


class ServiceProxy:
    """A service, as its callers see it: its methods typed, called through the agent."""

    __slots__ = ("_extension", "_methods", "_versions")

    def __init__(self, names: tuple[str, Sequence[str]], methods: Mapping[str, _Method]) -> None:
        """A proxy of the extension and versions in ``names``.

        Args:
            names: The extension, and the versions it serves or a caller may call, oldest
                first.
            methods: Its methods by name.
        """
        extension, versions = names
        # Private, every one: a public name would shadow a service's method of that name
        # (agy's review of M5.3j); read through `extension_of` and `versions_of`.
        self._extension = extension
        self._versions = tuple(versions)
        self._methods = dict(methods)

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


def fingerprint(signature: inspect.Signature, hints: Mapping[str, object]) -> str:
    """A short hash of what a function takes and gives, in the form that travels (DN48).

    Its parameters in order, and the JSON Schema of their stored form and of its result's
    (``schedr_codec.schema``): a field added, dropped, renamed or retyped in a class it takes or
    gives changes it, as a parameter does; a class renamed too (its definition's name). What
    only documents (titles, descriptions, examples) is left out: a docstring, or a Pydantic
    version wording its schema otherwise, changes nothing.

    Args:
        signature: The function's, without ``self`` or the channel.
        hints: Its annotations.

    Returns:
        16 hex digits.

    Raises:
        TypeModelError: For a type the codec doesn't store.
    """
    parameters = {
        p.name: (hints[p.name], p.default is not inspect.Parameter.empty)
        for p in signature.parameters.values()
    }
    shape = {
        "order": [[p.name, p.kind.name] for p in signature.parameters.values()],
        "schema": _without_docs(arguments_schema(parameters, hints["return"])),
    }
    return hashlib.sha256(json.dumps(shape, sort_keys=True).encode()).hexdigest()[:16]


_DOCUMENTING = frozenset({"title", "description", "examples", "$comment"})
"""A JSON Schema's keys that only document."""


def _without_docs(schema: object) -> object:
    """``schema`` without what only documents, at any depth.

    A schema's keywords are read as keywords; a map of names (``properties``, ``$defs``) as
    names, each value a schema: a field named ``title`` or ``default`` is the model's (agy's
    reviews). A value (``default``, ``const``, ``enum``) is data, kept whole.
    """
    if isinstance(schema, list):
        return [_without_docs(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    kept: dict[str, object] = {}
    for key, value in schema.items():
        if key in _DOCUMENTING:
            continue
        if key in _VALUES:
            kept[key] = value
        elif key in _SCHEMA_MAPS and isinstance(value, dict):
            kept[key] = {name: _without_docs(sub) for name, sub in value.items()}
        else:
            kept[key] = _without_docs(value)
    return kept


_VALUES = frozenset({"default", "const", "enum", "discriminator", "dependentRequired"})
"""A JSON Schema's keywords whose values are data, not schemas: a discriminator's tags and
``dependentRequired``'s names are the model's (agy's fourth review)."""

_SCHEMA_MAPS = frozenset({"properties", "$defs", "patternProperties", "dependentSchemas"})
"""A JSON Schema's keywords whose values map names to schemas."""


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
        answer = await caller(
            extension_of(proxy), versions_of(proxy), name, encoded, method.fingerprint
        )
        return decode(answer, method.hints["return"], at="")

    call.__name__ = name
    call.__qualname__ = f"{extension_of(proxy)}.{name}"
    _bound[call] = proxy
    return call


_bound: weakref.WeakKeyDictionary[Callable[..., object], ServiceProxy] = weakref.WeakKeyDictionary()
"""Each proxy's methods: the proxy they call (``add = counter.add`` still names ``counter``)."""


def proxy_of(function: object) -> ServiceProxy | None:
    """The proxy whose method ``function`` is, or ``None`` (for finding a task's services)."""
    try:
        return _bound.get(cast("Callable[..., object]", function))
    except TypeError:  # not weakly referable: no proxy's
        return None


def method_of(
    cls: type, name: str, where: str
) -> tuple[Callable[..., object], inspect.Signature] | None:
    """``cls``'s method ``name`` and its signature without ``self``; ``None`` when it has none.

    The one reader of an interface's and an implementation's methods: a service's, a plugin's
    ``call`` and ``cleanup`` (agy's review: each once dropped a first parameter unchecked). An
    instance method, ``self`` first: a static or class method, or one whose first parameter is
    annotated (``self`` left out), is refused, not read one parameter short.

    Raises:
        TypeError: For a static or class method, a value that isn't a method, or one not taking
            ``self`` first, naming it.
    """
    try:
        raw = inspect.getattr_static(cls, name)
    except AttributeError:
        return None
    if isinstance(raw, staticmethod | classmethod):
        kind = type(raw).__name__
        msg = f"{where} is a {kind}: make it a method, `self` first"
        raise TypeError(msg)
    if not inspect.isfunction(raw):
        msg = f"{where} isn't a method: it is {type(raw).__name__}"
        raise TypeError(msg)
    signature = inspect.signature(raw)
    parameters = list(signature.parameters.values())
    positional = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    first = parameters[0] if parameters else None
    if (
        first is None
        or first.kind not in positional
        or (first.name != "self" and first.annotation is not inspect.Parameter.empty)
    ):
        msg = f"{where} doesn't take `self` first: it is `def {name}{signature}`"
        raise TypeError(msg)
    return raw, signature.replace(parameters=parameters[1:])


def _public_methods(cls: type) -> list[str]:
    """``cls``'s public method names, hooks aside: its own and its bases', not ``object``'s."""
    names: set[str] = set()
    for base in cls.__mro__:
        if base.__module__ in {"builtins", "typing", "typing_extensions"}:
            continue
        for name, value in vars(base).items():
            if name.startswith("_") or name in HOOKS:
                continue
            if inspect.isfunction(value) or isinstance(value, staticmethod | classmethod):
                names.add(name)
    return sorted(names)


def _method(cls: type, name: str, what: str) -> _Method | None:
    """``cls``'s method ``name``, checked as a service's; ``None`` when it has none.

    ``async``, every parameter and the return annotated, no ``*args`` or ``**kwargs``
    (arguments go by name).

    Raises:
        TypeError: For one that isn't so, naming it.
    """
    where = f"`{what}.{name}`"
    found = method_of(cls, name, where)
    if found is None:
        return None
    function, without_self = found
    if not inspect.iscoroutinefunction(function):
        msg = f"{where} isn't `async`: a service's methods are `async def`"
        raise TypeError(msg)
    try:
        hints = type_hints(function, where)
    except TypeModelError as e:
        raise TypeError(str(e)) from e
    for parameter in without_self.parameters.values():
        if parameter.kind in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD):
            msg = f"{where} takes `*{parameter.name}`: a service's arguments go by name"
            raise TypeError(msg)
        if parameter.name not in hints:
            msg = f"{where}'s parameter `{parameter.name}` has no annotation"
            raise TypeError(msg)
    if "return" not in hints:
        msg = f"{where} has no return annotation (`-> None` for none)"
        raise TypeError(msg)
    hints.pop("self", None)
    return _Method(without_self, hints, fingerprint(without_self, hints))


def _methods(cls: type, what: str) -> dict[str, _Method]:
    """An interface's public methods that aren't hooks, each checked (see ``_method``).

    Raises:
        TypeError: For the first that isn't a service's method, or none, naming it.
    """
    found: dict[str, _Method] = {}
    for name in _public_methods(cls):
        method = _method(cls, name, what)
        if method is not None:
            found[name] = method
    if not found:
        msg = f"`{what}` has no public `async` method for its callers"
        raise TypeError(msg)
    return found


def _takes_positionally(signature: inspect.Signature, arguments: int) -> bool:
    """Whether a hook of ``signature`` (``self`` left out) takes exactly ``arguments``.

    By position, as the worker calls it (agy's fourth review: `*, attempt` passed, then failed).
    """
    parameters = list(signature.parameters.values())
    positional = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    return len(parameters) == arguments and all(p.kind in positional for p in parameters)


def _check_hooks(cls: type, what: str) -> None:
    """``on_closed`` is defined, and every hook defined is ``async`` with its arguments.

    Raises:
        TypeError: For the first that isn't so, naming it and what it should be.
    """
    for name, arguments in HOOKS.items():
        # Read as the methods are (agy's review: a static or class method passed here, then
        # failed at its first call): an instance method, `self` first.
        found = method_of(cls, name, f"`{what}.{name}`")
        hook = None if found is None else found[0]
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
        if found is not None and not _takes_positionally(found[1], arguments):
            msg = f"`{what}.{name}` takes the wrong arguments: it is {shown}"
            raise TypeError(msg)


def _names(name: str, versions: Sequence[str]) -> tuple[str, Sequence[str]]:
    if not versions:
        msg = f"the {name} service serves no version: give `versions=`"
        raise ValueError(msg)
    return name, versions


def connect_service[S](shell: Callable[..., S], *, name: str, versions: Sequence[str]) -> S:
    """A service as its callers see it, from ``shell`` (decisions 537, 539, DN48).

    ``shell`` is a ``Protocol`` with its methods' signatures and types, no bodies: an extension's
    interface module, what a DAG imports, holds it and this proxy; its program serves the proxy
    (``serve_service(proxy, implementation=...)``), or a program in another language does::

        class SparkApi(Protocol):
            async def submit(self, job: Job) -> Submitted: ...

        spark = connect_service(SparkApi, name="spark", versions=["1.0"])

    Args:
        shell: Its methods, ``async``, typed.
        name: The extension.
        versions: The versions its signatures fit, oldest first. A caller may call any of them:
            placed on a worker serving one, it calls the last it serves there (a rolling upgrade
            runs on both); ``at_version`` pins one.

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
    proxy = ServiceProxy(_names(name, versions), _methods(shell, what))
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
        service: A ``connect_service`` proxy.
        version: One of its versions.

    Returns:
        The proxy, pinned, typed as ``service``.

    Raises:
        TypeError: When ``service`` isn't a proxy.
        ValueError: When ``version`` isn't one it lists.
    """
    if not isinstance(service, ServiceProxy):
        msg = "at_version pins what connect_service returned"
        raise TypeError(msg)
    if version not in versions_of(service):
        listed = ", ".join(versions_of(service))
        msg = f"the {extension_of(service)} service lists {listed}, not {version}"
        raise ValueError(msg)
    pinned = ServiceProxy((extension_of(service), [version]), methods_of(service))
    # The same calls, one version (decision 537); typed as what it pins.
    return cast("S", pinned)


def _on_call(
    extension: str, methods: Mapping[str, _Method], implementation: object
) -> Callable[[ServiceAttempt, str, object], Awaitable[object]]:
    """The handler of a service's calls.

    Arguments are decoded by the implementation's annotations, its method called, its result
    encoded.
    """

    async def on_call(_attempt: ServiceAttempt, method: str, args: object) -> object:
        found = methods.get(method)
        if found is None:
            msg = f"the {extension} service has no method `{method}`"
            raise ValueError(msg)
        if not isinstance(args, dict):
            msg = f"{extension}.{method}: its arguments aren't an object by name"
            raise CodecError("", msg)
        given = cast("dict[str, object]", args)
        unknown = set(given) - set(found.signature.parameters)
        if unknown:
            msg = f"{extension}.{method} has no parameter {', '.join(sorted(unknown))}"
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


def implemented(service: ServiceProxy, implementation: object) -> dict[str, _Method]:
    """``implementation``'s methods for ``service``'s, each checked against its interface.

    Args:
        service: The interface's proxy.
        implementation: The service's object.

    Returns:
        Its methods by name, those the interface has.

    Raises:
        TypeError: For a method of the interface it lacks, one whose fingerprint differs (its
            signature or types), or hooks of the wrong form, naming what and both signatures.
    """
    cls = type(implementation)
    what = cls.__qualname__
    _check_hooks(cls, what)
    extension = extension_of(service)
    # The interface's methods only: an implementation's helpers are its own (agy's review).
    given: dict[str, _Method] = {}
    for name, wanted in methods_of(service).items():
        have = _method(cls, name, what)
        if have is None:
            msg = (
                f"the {extension} service's implementation `{what}` has no method `{name}` of "
                f"its interface: `async def {name}{wanted.signature}`"
            )
            raise TypeError(msg)
        if have.fingerprint != wanted.fingerprint:
            msg = (
                f"the {extension} service's implementation doesn't fit its interface: `{name}` "
                f"is {wanted.signature} there ({wanted.fingerprint}), {have.signature} here "
                f"({have.fingerprint})"
            )
            raise TypeError(msg)
        given[name] = have
    return given


def serve_service(
    service: object, *, implementation: object, environ: Mapping[str, str] | None = None
) -> int:
    """Runs ``implementation`` as the service ``service`` declares, until the worker stops it.

    ``service`` is the interface's proxy (``connect_service``), ``implementation`` the object
    whose methods answer its calls (decision note 48). Checked at its start: every method of the
    interface, each with the interface's signature and types (its fingerprint), and its hooks
    (``on_closed`` required; ``start``, ``stop``, ``on_drained``, ``on_resumed`` optional)::

        raise SystemExit(serve_service(spark, implementation=Spark()))

    Args:
        service: What ``connect_service`` returned.
        implementation: The service's object.
        environ: The environment (``os.environ`` by default).

    Returns:
        The exit code, as ``serve``'s; 2 when ``implementation`` doesn't fit ``service``.

    Raises:
        TypeError: When ``service`` isn't a ``connect_service`` proxy.
    """
    if not isinstance(service, ServiceProxy):
        msg = f"serve_service serves what connect_service returned, got {service!r}"
        raise TypeError(msg)
    try:
        methods = implemented(service, implementation)
    except TypeError as e:
        print(e, file=sys.stderr)
        return 2
    hooks = {name: getattr(implementation, name, None) for name in HOOKS if name != "on_closed"}
    # Checked above: it has `on_closed`.
    on_closed = cast("ServiceHooks", implementation).on_closed
    return serve(
        _on_call(extension_of(service), methods, implementation),
        name=extension_of(service),
        versions=versions_of(service),
        start=cast("Callable[[ServiceContext], Awaitable[None]] | None", hooks["start"]),
        on_closed=on_closed,
        stop=cast("Callable[[], Awaitable[None]] | None", hooks["stop"]),
        on_drained=cast("Callable[[], Awaitable[None]] | None", hooks["on_drained"]),
        on_resumed=cast("Callable[[], Awaitable[None]] | None", hooks["on_resumed"]),
        environ=environ,
        methods=tuple(methods),
        signatures={name: method.fingerprint for name, method in methods.items()},
    )
