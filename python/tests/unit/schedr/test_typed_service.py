"""Typed services (decisions 537, 539, DN48): connect_service declares, serve_service implements."""

import asyncio
import json
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol

import pytest

from schedr_extension import (
    ServiceAttempt,
    ServiceError,
    at_version,
    connect_service,
    install_caller,
    serve_service,
)
from schedr_extension._typed import _on_call, implemented, methods_of
from schedr_extension.schemas import main, method_schemas

type Call = tuple[str, tuple[str, ...], str, dict[str, object], str]


@dataclass(frozen=True)
class Job:
    name: str
    days: int


@dataclass(frozen=True)
class Submitted:
    job_id: str


class SparkApi(Protocol):
    """The interface: two methods' signatures."""

    async def submit(self, job: Job, priority: int = 0) -> Submitted: ...
    async def count(self) -> int: ...


class Spark:
    """The implementation: the methods, and the hooks it has."""

    def __init__(self) -> None:
        self.closed: list[str] = []

    async def submit(self, job: Job, priority: int = 0) -> Submitted:
        """Its docstring isn't part of its signature."""
        return Submitted(f"{job.name}-{job.days}-{priority}")

    async def count(self) -> int:
        return 3

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        self.closed.append(attempt.attempt_id)

    async def stop(self) -> None:
        pass


SPARK = connect_service(SparkApi, name="spark", versions=["1.0"])
"""A module-level service, for the schemas' command."""


@pytest.fixture
def calls() -> Iterator[list[Call]]:
    """A caller installed: each call kept, its answer `{"job_id": "j-1"}` (`3` to `count`)."""
    made: list[Call] = []

    async def caller(
        extension: str,
        versions: tuple[str, ...],
        method: str,
        args: dict[str, object],
        signature: str,
    ) -> object:
        made.append((extension, versions, method, args, signature))
        return 3 if method == "count" else {"job_id": "j-1"}

    install_caller(caller)
    yield made
    install_caller(None)


def test_a_call_encodes_its_arguments_and_decodes_the_answer(calls: list[Call]) -> None:
    service = connect_service(SparkApi, name="spark", versions=["1.0", "1.1"])
    submitted = asyncio.run(service.submit(Job("load", 7)))
    assert submitted == Submitted("j-1")
    # By name, its default given, the versions and the method's fingerprint with it.
    extension, versions, method, args, signature = calls[0]
    assert (extension, versions, method) == ("spark", ("1.0", "1.1"), "submit")
    assert args == {"job": {"name": "load", "days": 7}, "priority": 0}
    assert signature == methods_of(service)["submit"].fingerprint


def test_a_call_outside_a_task_says_where_calls_work() -> None:
    with pytest.raises(ServiceError, match="outside a task, a sensor or a trigger"):
        asyncio.run(SPARK.count())


class WithHooks(Protocol):
    async def submit(self, job: Job) -> Submitted: ...
    async def stop(self) -> None: ...


def test_a_hook_or_an_unknown_name_on_the_proxy_is_refused() -> None:
    service = connect_service(WithHooks, name="spark", versions=["1.0"])
    with pytest.raises(AttributeError, match="the worker calls it"):
        _ = service.stop
    with pytest.raises(AttributeError, match="no method `nope`"):
        _ = service.nope  # pyright: ignore[reportAttributeAccessIssue]


def test_wrong_arguments_and_a_value_not_fitting_its_type_are_refused_before_the_call(
    calls: list[Call],
) -> None:
    with pytest.raises(TypeError, match=r"spark\.submit"):
        asyncio.run(SPARK.submit())  # pyright: ignore[reportCallIssue]
    with pytest.raises(ValueError, match="job"):
        asyncio.run(SPARK.submit("not a job"))  # pyright: ignore[reportArgumentType]
    assert calls == []


class NotAsync(Protocol):
    def submit(self) -> int: ...


class Unannotated(Protocol):
    async def submit(self, job) -> int: ...  # pyright: ignore[reportMissingParameterType]


class Starred(Protocol):
    async def submit(self, *jobs: int) -> int: ...


@pytest.mark.parametrize(
    ("shell", "says"),
    [
        (NotAsync, r"`NotAsync\.submit` isn't `async`"),
        (Unannotated, "parameter `job` has no annotation"),
        (Starred, r"takes `\*jobs`"),
    ],
)
def test_an_interface_that_isnt_a_services_is_refused_naming_what(shell: type, says: str) -> None:
    with pytest.raises(TypeError, match=says):
        connect_service(shell, name="spark", versions=["1.0"])


def test_a_service_needs_a_version_and_a_class() -> None:
    with pytest.raises(ValueError, match="versions="):
        connect_service(SparkApi, name="spark", versions=[])
    with pytest.raises(TypeError, match="takes a class"):
        connect_service(lambda: SparkApi, name="spark", versions=["1.0"])


class NoOnClosed:
    async def submit(self, job: Job, priority: int = 0) -> Submitted:
        return Submitted("x")

    async def count(self) -> int:
        return 1


class WrongHook(Spark):
    def on_drained(self) -> None:  # pyright: ignore[reportIncompatibleMethodOverride]
        pass


class Missing:
    async def submit(self, job: Job, priority: int = 0) -> Submitted:
        return Submitted("x")

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        pass


class Renamed(Spark):
    async def submit(self, job: Job, urgency: int = 0) -> Submitted:  # pyright: ignore[reportIncompatibleMethodOverride]
        return Submitted("x")


@dataclass(frozen=True)
class JobV2:
    """`Job` with a field more: of the same name in a program built against a newer interface."""

    name: str
    days: int
    queue: str


JobV2.__name__ = JobV2.__qualname__ = "Job"


class FieldAdded(Spark):
    async def submit(self, job: JobV2, priority: int = 0) -> Submitted:  # pyright: ignore[reportIncompatibleMethodOverride]
        return Submitted("x")


@pytest.mark.parametrize(
    ("implementation", "says"),
    [
        (NoOnClosed(), "has no `on_closed"),
        (WrongHook(), "`WrongHook.on_drained` isn't `async`"),
        (Missing(), "has no method `count` of its interface"),
        (Renamed(), "`submit` is (job: "),
        # The same names, a field more in a class it takes: the fingerprint is its stored form's.
        (FieldAdded(), "`submit` is (job: "),
    ],
)
def test_an_implementation_not_fitting_its_interface_is_refused_at_its_start(
    implementation: object, says: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(TypeError) as raised:
        implemented(SPARK, implementation)
    assert says in str(raised.value), raised.value
    assert serve_service(SPARK, implementation=implementation, environ={}) == 2
    assert says in capsys.readouterr().err


def test_a_docstring_or_a_classes_module_changes_no_fingerprint() -> None:
    methods = implemented(SPARK, Spark())
    assert methods["submit"].fingerprint == methods_of(SPARK)["submit"].fingerprint


def test_the_service_side_decodes_by_name_calls_and_encodes_its_result() -> None:
    implementation = Spark()
    on_call = _on_call("spark", implemented(SPARK, implementation), implementation)
    attempt = ServiceAttempt("a1", "spark", "1.0")
    answer = asyncio.run(
        on_call(attempt, "submit", {"job": {"name": "load", "days": 7}, "priority": 2})
    )
    assert answer == {"job_id": "load-7-2"}
    with pytest.raises(ValueError, match="no method `nope`"):
        asyncio.run(on_call(attempt, "nope", {}))
    with pytest.raises(ValueError, match="no parameter extra"):
        asyncio.run(on_call(attempt, "count", {"extra": 1}))


def test_serve_service_serves_only_an_interfaces_proxy() -> None:
    with pytest.raises(TypeError, match="serves what connect_service returned"):
        serve_service(Spark(), implementation=Spark())


def test_a_pinned_service_calls_one_version_and_a_version_it_lacks_is_refused(
    calls: list[Call],
) -> None:
    service = connect_service(SparkApi, name="spark", versions=["1.0", "1.1"])
    asyncio.run(at_version(service, "1.0").count())
    assert calls[0][:3] == ("spark", ("1.0",), "count")
    with pytest.raises(ValueError, match=r"lists 1\.0, 1\.1, not 2\.0"):
        at_version(service, "2.0")


class FakeChannel:
    """A channel to the agent: each ask kept, answered from `answers`."""

    def __init__(self, *answers: dict[str, object]) -> None:
        self.asked: list[dict[str, object]] = []
        self.answers = list(answers)

    def ask(self, message: dict[str, object]) -> dict[str, object]:
        self.asked.append(dict(message))
        return self.answers.pop(0)


def test_a_tasks_caller_asks_the_agent_and_decodes_or_raises_its_answer() -> None:
    from schedr.runner.task import service_caller  # noqa: PLC0415 (the runner's, not the API's)

    channel = FakeChannel(
        {"type": "service_answer", "result": {"job_id": "j-9"}},
        {"type": "service_failed", "message": "the `spark` service is restarting"},
    )
    service = connect_service(SparkApi, name="spark", versions=["1.0", "1.1"])

    async def calls() -> Submitted:
        install_caller(service_caller(channel))
        submitted = await service.submit(Job("load", 3))
        with pytest.raises(ServiceError, match="restarting"):
            await service.count()
        return submitted

    assert asyncio.run(calls()) == Submitted("j-9")
    assert channel.asked[0] == {
        "type": "service_call",
        "extension": "spark",
        "versions": ["1.0", "1.1"],
        "method": "submit",
        "args": {"job": {"name": "load", "days": 3}, "priority": 0},
        "signature": methods_of(service)["submit"].fingerprint,
    }


def test_a_services_and_a_plugins_methods_have_schemas_and_fingerprints(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from schedr_extension import ExtensionChannel, connect_plugin  # noqa: PLC0415

    schemas = method_schemas(SPARK)
    assert set(schemas) == {"submit", "count"}
    assert schemas["submit"]["arguments"]["required"] == ["job"]
    assert schemas["count"]["returns"]["type"] == "integer"
    assert schemas["submit"]["fingerprint"] == methods_of(SPARK)["submit"].fingerprint

    class Run(Protocol):
        async def call(self, channel: ExtensionChannel, job: Job) -> Submitted: ...

    plugin = connect_plugin(Run, name="spark", versions=["1.0"])
    assert method_schemas(plugin)["run"]["returns"] == {"$ref": "#/$defs/Submitted"}
    assert method_schemas(plugin)["run"]["fingerprint"] == plugin.fingerprint
    assert main(["tests.unit.schedr.test_typed_service:SPARK"]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert set(printed) == {"submit", "count"}
    for wrong in ["tests.unit.schedr.test_typed_service:nothing", "nope", "no_such_module:x"]:
        assert main([wrong]) == 2, wrong
    assert "can't import `no_such_module`" in capsys.readouterr().err


class ShadowingApi(Protocol):
    """Methods named as a proxy's attributes once were."""

    async def versions(self) -> list[str]: ...
    async def extension(self, x: int, /) -> int: ...


class Shadowing:
    async def versions(self) -> list[str]:
        return ["1.0"]

    async def extension(self, x: int, /) -> int:
        return x

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        pass


def test_any_method_name_is_the_services_and_positional_only_ones_work() -> None:
    service = connect_service(ShadowingApi, name="shadow", versions=["1.0"])
    called: list[str] = []

    async def caller(
        extension: str,
        versions: tuple[str, ...],
        method: str,
        args: dict[str, object],
        signature: str,
    ) -> object:
        del extension, versions, args, signature
        called.append(method)
        return ["1.0"]

    async def call() -> list[str]:
        install_caller(caller)
        return await service.versions()

    assert asyncio.run(call()) == ["1.0"]
    assert called == ["versions"]
    implementation = Shadowing()
    on_call = _on_call("shadow", implemented(service, implementation), implementation)
    attempt = ServiceAttempt("a1", "shadow", "1.0")
    assert asyncio.run(on_call(attempt, "extension", {"x": 4})) == 4
    assert set(method_schemas(service)) == {"versions", "extension"}


class WithHelpers(Spark):
    """An implementation's own helpers: not the interface's, not checked as its methods."""

    def double(self, n: int) -> int:
        return 2 * n

    async def pool(self) -> object:
        return object()

    def untyped(self, x):  # pyright: ignore[reportMissingParameterType, reportUnknownParameterType]
        return x  # pyright: ignore[reportUnknownVariableType]


def test_an_implementations_own_helpers_are_its_own() -> None:
    assert set(implemented(SPARK, WithHelpers())) == {"submit", "count"}


class NoSelf(Protocol):
    async def add(x: int, y: int) -> int: ...  # pyright: ignore[reportSelfClsParameterName]  # noqa: N805


class StaticAdd(Protocol):
    @staticmethod
    async def add(x: int) -> int: ...


class NoParameters(Protocol):
    async def ping() -> int: ...  # pyright: ignore[reportSelfClsParameterName]


@pytest.mark.parametrize(
    ("shell", "says"),
    [
        (NoSelf, "doesn't take `self` first"),
        (StaticAdd, "is a staticmethod"),
        (NoParameters, "doesn't take `self` first"),
    ],
)
def test_a_method_without_self_is_refused_not_read_one_parameter_short(
    shell: type, says: str
) -> None:
    with pytest.raises(TypeError, match=says):
        connect_service(shell, name="calc", versions=["1.0"])


def _api(model: type) -> type:
    """An interface taking ``model`` and giving it back."""

    class Api(Protocol):
        async def put(self, value: model) -> model: ...  # pyright: ignore[reportInvalidTypeForm]

    return Api


def _fingerprint_of(model: type) -> str:
    proxy = connect_service(_api(model), name="m", versions=["1.0"])
    return methods_of(proxy)["put"].fingerprint


def test_what_only_documents_changes_no_fingerprint_and_a_field_named_so_does() -> None:
    from pydantic import BaseModel, Field  # noqa: PLC0415 (only this test)

    class Plain(BaseModel):
        title: str
        meta: dict[str, str] = {"title": "v1"}

    class Documented(BaseModel):
        """A model with documentation: its docstring, its fields' descriptions and examples."""

        title: str = Field(description="what it is called", examples=["x"])
        meta: dict[str, str] = Field(default={"title": "v1"}, title="Meta")

    class Retyped(BaseModel):
        title: int
        meta: dict[str, str] = {"title": "v1"}

    class OtherDefault(BaseModel):
        title: str
        meta: dict[str, str] = {"title": "v2"}

    for model in (Documented, Retyped, OtherDefault):
        model.__name__ = model.__qualname__ = "Plain"
    plain = _fingerprint_of(Plain)
    assert _fingerprint_of(Documented) == plain
    # A field named `title` is the model's: retyped, it changes the fingerprint; so does data.
    assert _fingerprint_of(Retyped) != plain
    assert _fingerprint_of(OtherDefault) != plain


class StaticHook(Spark):
    @staticmethod
    async def on_closed(a: object, b: object) -> None:  # pyright: ignore[reportIncompatibleMethodOverride]
        del a, b


class ClassHook(Spark):
    @classmethod
    async def on_closed(cls, a: object, b: object) -> None:  # pyright: ignore[reportIncompatibleMethodOverride]
        del a, b


@pytest.mark.parametrize(
    ("implementation", "says"),
    [(StaticHook(), "is a staticmethod"), (ClassHook(), "is a classmethod")],
)
def test_a_hook_is_read_as_a_method_is(implementation: object, says: str) -> None:
    # agy's review of M5.3j, round 3: accepted, it failed at its first call.
    with pytest.raises(TypeError, match=says):
        implemented(SPARK, implementation)


def test_documentation_inside_a_field_named_as_a_keyword_changes_no_fingerprint() -> None:
    from pydantic import BaseModel, Field  # noqa: PLC0415 (only this test)

    class Plain(BaseModel):
        default: str
        const: int
        enum: str

    class Documented(BaseModel):
        default: str = Field(description="fallback value", examples=["x"])
        const: int = Field(title="The Const", description="constant")
        enum: str = Field(description="enum label")

    class Retyped(BaseModel):
        default: int
        const: int
        enum: str

    for model in (Documented, Retyped):
        model.__name__ = model.__qualname__ = "Plain"
    assert _fingerprint_of(Documented) == _fingerprint_of(Plain)
    assert _fingerprint_of(Retyped) != _fingerprint_of(Plain), "the field is the model's"


class KeywordHook(Spark):
    async def on_closed(self, *, attempt: ServiceAttempt) -> None:  # pyright: ignore[reportIncompatibleMethodOverride]
        del attempt


class KeywordsHook(Spark):
    async def on_closed(self, **kwargs: object) -> None:  # pyright: ignore[reportIncompatibleMethodOverride]
        del kwargs


@pytest.mark.parametrize("implementation", [KeywordHook(), KeywordsHook()])
def test_a_hook_takes_its_arguments_by_position_as_the_worker_gives_them(
    implementation: object,
) -> None:
    # agy's fourth review of M5.3j: accepted, it failed at its first call.
    with pytest.raises(TypeError, match="takes the wrong arguments"):
        implemented(SPARK, implementation)


def test_a_discriminators_mapping_and_dependent_required_are_data() -> None:
    from schedr_extension._typed import _without_docs  # noqa: PLC0415 (a private reader)

    schema = {
        "title": "Item",
        "discriminator": {"propertyName": "kind", "mapping": {"title": "#/$defs/C"}},
        "dependentRequired": {"description": ["a"]},
    }
    assert _without_docs(schema) == {
        "discriminator": {"propertyName": "kind", "mapping": {"title": "#/$defs/C"}},
        "dependentRequired": {"description": ["a"]},
    }
