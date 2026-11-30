"""The services a task calls, found when its DAG is read (decisions 536, 537)."""

import types
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any, Protocol

import pytest

from schedr import Dag, resource, task
from schedr._build import services_of
from schedr._model import registry
from schedr_extension import at_version, connect_service
from schedr_extension._typed import extension_of


class Spark(Protocol):
    async def submit(self, job: str) -> str: ...


class Store(Protocol):
    async def put(self, key: str) -> None: ...


spark = connect_service(Spark, name="spark", versions=["1.0", "1.1"])
store = connect_service(Store, name="store", versions=["2.0"])
extension = types.ModuleType("acme_extension")
extension.store = store  # pyright: ignore[reportAttributeAccessIssue]
# `import acme.api`: a proxy in a submodule; `import helpers`: a DAG's own function in a module.
package = types.ModuleType("acme")
package.api = types.ModuleType("acme.api")  # pyright: ignore[reportAttributeAccessIssue]
# Named in no global of this module: found through the submodule alone.
package.api.deep = connect_service(Spark, name="deep", versions=["1.0"])  # pyright: ignore[reportAttributeAccessIssue]


async def _put_in_store() -> None:
    await store.put("k")


helpers = types.ModuleType("helpers")
helpers.put = _put_in_store  # pyright: ignore[reportAttributeAccessIssue]
submit_job = spark.submit  # a proxy's method bound to a name
hidden = {"store": store}  # a service reached so that only `uses=` can name it


def services_of_the_dag() -> dict[str, Any]:
    (dag,) = registry.take_defined()
    return {t["id"]: t["settings"].get("services") for t in dag.to_json()["tasks"]}


def test_a_service_a_task_calls_is_found_by_name_through_a_module_and_in_a_nested_function() -> (
    None
):
    @task
    async def direct() -> str:
        return await spark.submit("a")

    @task
    async def through_a_module() -> None:
        await extension.store.put("k")

    @task
    async def nested() -> str:
        async def inner() -> str:
            return await spark.submit("b")

        return await inner()

    @task
    def plain() -> int:
        return 1

    with Dag("d"):
        direct()
        through_a_module()
        nested()
        plain()
    services = services_of_the_dag()
    assert services["direct"] == [{"name": "spark", "versions": ["1.0", "1.1"]}]
    assert services["through_a_module"] == [{"name": "store", "versions": ["2.0"]}]
    assert services["nested"] == [{"name": "spark", "versions": ["1.0", "1.1"]}]
    assert services["plain"] is None


def test_a_service_named_in_uses_is_added_and_a_pin_narrows_its_versions() -> None:
    helper = spark

    def calls_indirectly() -> object:
        return helper

    @task(uses=[store])
    async def named() -> None:
        calls_indirectly()

    pinned = at_version(spark, "1.0")

    @task(uses=[pinned])
    async def both() -> str:
        return await spark.submit("c")

    with Dag("d"):
        named()
        both()
    services = services_of_the_dag()
    assert {"name": "store", "versions": ["2.0"]} in services["named"]
    assert services["both"] == [{"name": "spark", "versions": ["1.0"]}]


def test_a_service_called_at_no_common_version_is_refused() -> None:
    newer = connect_service(Spark, name="spark", versions=["2.0"])

    @task(uses=[newer])
    async def clash() -> str:
        return await spark.submit("d")

    with pytest.raises(TypeError, match="no version in common"), Dag("d"):
        clash()
    registry.take_defined()


def test_a_service_a_trigger_calls_is_found_too() -> None:
    from schedr import Event, trigger  # noqa: PLC0415 (only this test)

    @trigger
    async def watch(after: str | None) -> AsyncIterator[Event[int]]:
        await spark.submit("w")
        yield Event(f"k{after}", 1)

    with Dag("d", trigger=watch()):
        pass
    (dag,) = registry.take_defined()
    settings = dag.to_json()["trigger"]["task"]["settings"]
    assert settings["services"] == [{"name": "spark", "versions": ["1.0", "1.1"]}]


@dataclass
class Job:
    job_id: str


async def undo_job(day: str, handles: list[Job]) -> None:
    del day, handles
    await store.put("undone")


def test_a_resources_cleanup_and_a_tasks_own_cleanup_are_scanned_too() -> None:
    @resource
    def session() -> str:
        return "s"

    @session.cleanup
    async def close(s: str) -> None:
        del s
        await spark.submit("close")

    @task
    def use(s: str) -> None:
        del s

    @task(cleanup=undo_job)
    def export(day: str) -> None:
        del day

    with Dag("d"):
        use(session())
        export("2026-11-30")
    services = services_of_the_dag()
    assert services["session.cleanup"] == [{"name": "spark", "versions": ["1.0", "1.1"]}]
    assert services["export"] == [{"name": "store", "versions": ["2.0"]}]


def test_a_triggers_uses_names_its_services_and_refuses_anything_else() -> None:
    from schedr import Event, trigger  # noqa: PLC0415 (only this test)

    async def watching(after: str | None) -> AsyncIterator[Event[int]]:
        await hidden["store"].put("k")
        yield Event(f"k{after}", 1)

    assert services_of(watching) == []  # named by `uses=` alone
    watch = trigger(uses=[store])(watching)

    with Dag("d", trigger=watch()):
        pass
    (dag,) = registry.take_defined()
    settings = dag.to_json()["trigger"]["task"]["settings"]
    assert settings["services"] == [{"name": "store", "versions": ["2.0"]}]
    with pytest.raises(TypeError, match="a trigger has no resources"):

        @trigger(uses=["not a service"])
        async def wrong(after: str | None) -> AsyncIterator[Event[int]]:
            yield Event(f"k{after}", 1)


def test_library_code_isnt_followed_for_services() -> None:
    import json  # noqa: PLC0415 (only this test)

    from schedr._build import _library_code  # noqa: PLC0415

    def helper() -> object:
        return spark

    assert _library_code(json.dumps)
    assert _library_code(connect_service)
    assert not _library_code(helper)


def test_a_service_reached_through_a_submodule_a_modules_function_or_a_bound_method_is_found() -> (
    None
):
    async def through_a_submodule() -> str:
        return await package.api.deep.submit("j")  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]

    async def through_a_helper() -> None:
        await helpers.put()  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]

    async def through_a_bound_method() -> str:
        return await submit_job("j")

    assert [extension_of(p) for p in services_of(through_a_submodule)] == ["deep"]
    assert services_of(through_a_helper) == [store]
    assert services_of(through_a_bound_method) == [spark]


def test_a_dag_beside_a_library_folder_isnt_library_code(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys  # noqa: PLC0415 (only this test)
    import sysconfig  # noqa: PLC0415

    from schedr._build import _library_code  # noqa: PLC0415

    beside = types.ModuleType("beside_stdlib")
    beside.__file__ = sysconfig.get_paths()["stdlib"] + "_dags/dag.py"
    monkeypatch.setitem(sys.modules, "beside_stdlib", beside)

    def in_it() -> None:
        pass

    in_it.__module__ = "beside_stdlib"
    assert not _library_code(in_it)
