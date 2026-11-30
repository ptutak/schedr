"""Typed services (decisions 537, 539): create_service, connect_service, serve_service."""

import asyncio
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol

import pytest

from schedr_extension import (
    ServiceAttempt,
    ServiceError,
    at_version,
    connect_service,
    create_service,
    install_caller,
    serve_service,
)
from schedr_extension._typed import (
    _on_call,
)
from schedr_extension.schemas import method_schemas


@dataclass(frozen=True)
class Job:
    name: str
    days: int


@dataclass(frozen=True)
class Submitted:
    job_id: str


class Spark:
    """A service: two methods, and the hooks it has."""

    def __init__(self) -> None:
        self.closed: list[str] = []

    async def submit(self, job: Job, priority: int = 0) -> Submitted:
        return Submitted(f"{job.name}-{job.days}-{priority}")

    async def count(self) -> int:
        return 3

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        self.closed.append(attempt.attempt_id)

    async def stop(self) -> None:
        pass


SPARK = create_service(Spark(), name="spark", versions=["1.0"])
"""A module-level service, for the schemas' command."""


class SparkApi(Protocol):
    async def submit(self, job: Job, priority: int = 0) -> Submitted: ...


@pytest.fixture
def calls() -> Iterator[list[tuple[str, tuple[str, ...], str, dict[str, object]]]]:
    """A caller installed: each call kept, its answer `{"job_id": "j-1"}` (`3` to `count`)."""
    made: list[tuple[str, tuple[str, ...], str, dict[str, object]]] = []

    async def caller(
        extension: str, versions: tuple[str, ...], method: str, args: dict[str, object]
    ) -> object:
        made.append((extension, versions, method, args))
        return 3 if method == "count" else {"job_id": "j-1"}

    install_caller(caller)
    yield made
    install_caller(None)


def test_a_call_encodes_its_arguments_and_decodes_the_answer(
    calls: list[tuple[str, tuple[str, ...], str, dict[str, object]]],
) -> None:
    service = create_service(Spark(), name="spark", versions=["1.0", "1.1"])
    submitted = asyncio.run(service.submit(Job("load", 7)))
    assert submitted == Submitted("j-1")
    # By name, its default given, at the last version.
    assert calls == [
        ("spark", ("1.0", "1.1"), "submit", {"job": {"name": "load", "days": 7}, "priority": 0})
    ]


def test_a_call_outside_a_task_says_where_calls_work() -> None:
    service = create_service(Spark(), name="spark", versions=["1.0"])
    with pytest.raises(ServiceError, match="outside a task, a sensor or a trigger"):
        asyncio.run(service.count())


def test_a_hook_or_an_unknown_name_on_the_proxy_is_refused() -> None:
    service = create_service(Spark(), name="spark", versions=["1.0"])
    with pytest.raises(AttributeError, match="the worker calls it"):
        _ = service.stop
    with pytest.raises(AttributeError, match="no method `nope`"):
        _ = service.nope


def test_wrong_arguments_and_a_value_not_fitting_its_type_are_refused_before_the_call(
    calls: list[tuple[str, tuple[str, ...], str, dict[str, object]]],
) -> None:
    service = create_service(Spark(), name="spark", versions=["1.0"])
    with pytest.raises(TypeError, match=r"spark\.submit"):
        asyncio.run(service.submit())
    with pytest.raises(ValueError, match="job"):
        asyncio.run(service.submit("not a job"))
    assert calls == []


class NotAsync:
    def submit(self) -> int:
        return 1

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        pass


class NoOnClosed:
    async def submit(self) -> int:
        return 1


class WrongHook:
    async def submit(self) -> int:
        return 1

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        pass

    def on_drained(self) -> None:
        pass


class Unannotated:
    async def submit(self, job) -> int:  # pyright: ignore[reportMissingParameterType]
        return 1

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        pass


class Starred:
    async def submit(self, *jobs: int) -> int:
        return 1

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        pass


@pytest.mark.parametrize(
    ("service", "says"),
    [
        (NotAsync(), r"`NotAsync\.submit` isn't `async`"),
        (NoOnClosed(), "has no `on_closed"),
        (WrongHook(), r"`WrongHook\.on_drained` isn't `async`"),
        (Unannotated(), "parameter `job` has no annotation"),
        (Starred(), r"takes `\*jobs`"),
    ],
)
def test_a_class_that_isnt_a_services_is_refused_naming_what(service: object, says: str) -> None:
    with pytest.raises(TypeError, match=says):
        create_service(service, name="spark", versions=["1.0"])


def test_a_service_needs_a_version() -> None:
    with pytest.raises(ValueError, match="versions="):
        create_service(Spark(), name="spark", versions=[])


def test_the_service_side_decodes_by_name_calls_and_encodes_its_result() -> None:
    implementation = Spark()
    service = create_service(implementation, name="spark", versions=["1.0"])
    on_call = _on_call(service, implementation)
    attempt = ServiceAttempt("a1", "spark", "1.0")
    answer = asyncio.run(
        on_call(attempt, "submit", {"job": {"name": "load", "days": 7}, "priority": 2})
    )
    assert answer == {"job_id": "load-7-2"}
    with pytest.raises(ValueError, match="no method `nope`"):
        asyncio.run(on_call(attempt, "nope", {}))
    with pytest.raises(ValueError, match="no parameter extra"):
        asyncio.run(on_call(attempt, "count", {"extra": 1}))


def test_a_shell_gives_the_same_typed_calls_and_has_nothing_to_serve(
    calls: list[tuple[str, tuple[str, ...], str, dict[str, object]]],
) -> None:
    spark = connect_service(SparkApi, name="spark", versions=["1.0"])
    assert asyncio.run(spark.submit(Job("load", 1), priority=5)) == Submitted("j-1")
    assert calls[0][2:] == ("submit", {"job": {"name": "load", "days": 1}, "priority": 5})
    with pytest.raises(TypeError, match="no implementation to serve"):
        serve_service(spark)


def test_a_pinned_service_calls_one_version_and_a_version_it_lacks_is_refused(
    calls: list[tuple[str, tuple[str, ...], str, dict[str, object]]],
) -> None:
    service = create_service(Spark(), name="spark", versions=["1.0", "1.1"])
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
    service = create_service(Spark(), name="spark", versions=["1.0", "1.1"])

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
    }


def test_a_services_and_a_plugins_methods_have_schemas(capsys: pytest.CaptureFixture[str]) -> None:
    import json  # noqa: PLC0415 (only this test)

    from schedr_extension import ExtensionChannel, create_plugin  # noqa: PLC0415
    from schedr_extension.schemas import main, method_schemas  # noqa: PLC0415

    service = create_service(Spark(), name="spark", versions=["1.0"])
    schemas = method_schemas(service)
    assert set(schemas) == {"submit", "count"}
    assert schemas["submit"]["arguments"]["required"] == ["job"]
    assert schemas["count"]["returns"]["type"] == "integer"

    async def run(channel: ExtensionChannel, job: Job) -> Submitted:
        del channel
        return Submitted(job.name)

    plugin = create_plugin(run, name="spark", versions=["1.0"])
    assert method_schemas(plugin)["run"]["returns"] == {"$ref": "#/$defs/Submitted"}
    assert main(["tests.unit.schedr.test_typed_service:SPARK"]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert set(printed) == {"submit", "count"}
    for wrong in ["tests.unit.schedr.test_typed_service:nothing", "nope", "no_such_module:x"]:
        assert main([wrong]) == 2, wrong
    assert "can't import `no_such_module`" in capsys.readouterr().err


def test_a_shell_is_a_class() -> None:
    with pytest.raises(TypeError, match="takes a class"):
        connect_service(lambda: SparkApi, name="spark", versions=["1.0"])


class Shadowing:
    """Methods named as a proxy's attributes once were."""

    async def versions(self) -> list[str]:
        return ["1.0"]

    async def extension(self, x: int, /) -> int:
        return x

    async def on_closed(self, attempt: ServiceAttempt) -> None:
        pass


def test_any_method_name_is_the_services_and_positional_only_ones_work() -> None:
    implementation = Shadowing()
    service = create_service(implementation, name="shadow", versions=["1.0"])
    called: list[str] = []

    async def caller(
        extension: str, versions: tuple[str, ...], method: str, args: dict[str, object]
    ) -> object:
        del extension, versions, args
        called.append(method)
        return ["1.0"]

    async def call() -> list[str]:
        install_caller(caller)
        return await service.versions()

    assert asyncio.run(call()) == ["1.0"]
    assert called == ["versions"]
    on_call = _on_call(service, implementation)
    attempt = ServiceAttempt("a1", "shadow", "1.0")
    assert asyncio.run(on_call(attempt, "extension", {"x": 4})) == 4
    assert set(method_schemas(service)) == {"versions", "extension"}
