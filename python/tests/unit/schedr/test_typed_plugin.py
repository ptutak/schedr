"""Typed plugins (decision 538, DN48): connect_plugin's factory, serve_plugin with its code."""

import json
import socket
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol, cast

import pytest

from schedr import Dag, Data, task
from schedr._model import registry
from schedr.runner.protocol import Channel
from schedr_codec.outcome import Outcome
from schedr_extension import ExtensionChannel, Handle, Plugin, connect_plugin, serve_plugin
from schedr_extension._typed_plugin import PluginShape


class Rows(Data):
    count: int


class Missing(Data):
    table: str


class Load(Protocol):
    """The interface: the plugin's function and its cleanup, signatures only."""

    async def call(
        self, channel: ExtensionChannel, rows: Rows, days: int = 1
    ) -> Rows | Missing: ...
    async def cleanup(self, channel: ExtensionChannel, handles: Sequence[Handle]) -> None: ...


loader = connect_plugin(Load, name="spark", versions=["1.0", "1.1"])


cleaned: list[Sequence[Handle]] = []


class Loader:
    """The program: the code, the interface's methods."""

    async def call(self, channel: ExtensionChannel, rows: Rows, days: int = 1) -> Rows | Missing:
        del channel
        return Rows(rows.count * days) if rows.count else Missing("events")

    async def cleanup(self, channel: ExtensionChannel, handles: Sequence[Handle]) -> None:
        del channel
        cleaned.append(handles)


def the_task(document: dict[str, Any], task_id: str) -> dict[str, Any]:
    return next(t for t in document["tasks"] if t["id"] == task_id)


def test_the_factory_makes_an_extension_task_with_typed_arguments_and_outcomes() -> None:
    @task
    def extract() -> Rows:
        return Rows(2)

    @task
    def report(rows: Rows) -> None:
        del rows

    with Dag("d"):
        found = loader(extract(), days=3)
        report(found.on(Rows))
        loader.override(task_id="nightly")(Rows(5))
    (dag,) = registry.take_defined()
    document = dag.to_json()
    made = the_task(document, "load")
    assert (made["kind"], made["name"], made["version"]) == ("extension", "spark", "1.1")
    assert made["arguments"]["days"] == {"literal": 3}
    assert made["arguments"]["rows"]["ref"]["task"] == "extract"
    assert made["signature"] == loader.fingerprint
    assert [o["name"] for o in made["outcomes"]] == ["Rows", "Missing"]
    assert the_task(document, "nightly")["arguments"]["rows"] == {"literal": {"count": 5}}
    edges = {(e["from"], e["to"]) for e in document["edges"]}
    assert {("extract", "load"), ("load", "report")} <= edges


def test_an_argument_not_fitting_its_type_or_not_taken_is_refused() -> None:
    with pytest.raises(TypeError), Dag("d"):
        loader("not rows")  # pyright: ignore[reportArgumentType]
    registry.take_defined()
    with pytest.raises(TypeError, match="unexpected keyword"), Dag("d"):
        loader(Rows(1), weeks=2)  # pyright: ignore[reportCallIssue]
    registry.take_defined()


class Blocking(Protocol):
    def call(self, channel: ExtensionChannel) -> int: ...


class Unannotated(Protocol):
    async def call(self, channel: ExtensionChannel, rows) -> int: ...  # pyright: ignore[reportMissingParameterType]


class NoCall(Protocol):
    async def run(self, channel: ExtensionChannel) -> int: ...


def test_an_interface_that_isnt_a_typed_plugins_is_refused() -> None:
    with pytest.raises(TypeError, match="isn't `async`"):
        connect_plugin(Blocking, name="x", versions=["1"])  # pyright: ignore[reportArgumentType]
    with pytest.raises(TypeError, match="`rows` has no annotation"):
        connect_plugin(Unannotated, name="x", versions=["1"])
    with pytest.raises(TypeError, match="has no `call`"):
        connect_plugin(NoCall, name="x", versions=["1"])  # pyright: ignore[reportArgumentType]
    with pytest.raises(TypeError, match="takes a class"):
        connect_plugin(lambda: Load, name="x", versions=["1"])  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="versions="):
        connect_plugin(Load, name="x", versions=[])


def served(message: dict[str, Any], argv: Sequence[str] = ()) -> tuple[dict[str, Any], int]:
    """``serve_plugin(loader)`` with its code given ``message``: see ``served_by``."""
    return served_by(loader, Loader(), message, argv)


def served_by(
    plugin: Plugin[..., object],
    implementation: PluginShape[..., object],
    message: dict[str, Any],
    argv: Sequence[str] = (),
) -> tuple[dict[str, Any], int]:
    """``serve_plugin(plugin, implementation=...)`` given ``message`` by a worker on a socket
    pair; its answer."""
    worker_end, plugin_end = socket.socketpair()
    worker = Channel(worker_end)
    codes: list[int] = []
    fd = str(plugin_end.detach())
    thread = threading.Thread(
        target=lambda: codes.append(
            serve_plugin(
                plugin,
                implementation=implementation,
                argv=list(argv),
                environ={"SCHEDR_AGENT_FD": fd},
            )
        )
    )
    thread.start()
    try:
        assert worker.receive()["type"] == "hello"
        worker.send({"type": "welcome"})
        worker.send(message)
        answer = worker.receive()
    finally:
        worker.close()
        thread.join(10)
    return answer, codes[0]


def message(
    arguments: dict[str, object], signature: str | None, cleanup: list[object] | None = None
) -> dict[str, Any]:
    written: dict[str, Any] = {
        "id": "load",
        "kind": "extension",
        "name": "spark",
        "version": "1.1",
        "payload": None,
        "settings": {"max_output_size": 1024},
        "outcomes": [{"name": "Rows"}, {"name": "Missing"}],
    }
    if signature is not None:
        written["signature"] = signature
    sent: dict[str, Any] = {
        "type": "extension_task",
        "dag_file": {"root": "etl", "root_dir": "/dags/etl", "path": "x.py"},
        "dag_id": "d",
        "task": written,
        "inputs": {},
        "run": {"run_id": "r-1", "try_number": 1},
        "sys_path": [],
        "arguments": arguments,
    }
    if cleanup is not None:
        sent["cleanup"] = cleanup
    return sent


def test_the_plugin_decodes_its_arguments_and_names_its_outcome() -> None:
    answer, code = served(message({"rows": {"count": 4}, "days": 2}, loader.fingerprint))
    assert code == 0
    assert answer == {"type": "task_succeeded", "output": {"count": 8}, "outcome": "Rows"}
    answer, _ = served(message({"rows": {"count": 0}}, loader.fingerprint))
    assert answer["output"] == {"table": "events"}
    assert answer["outcome"] == "Missing"


def test_a_task_written_for_another_signature_fails_naming_both() -> None:
    answer, code = served(message({"rows": {"count": 4}}, "0123456789abcdef"))
    assert code == 1
    assert answer["type"] == "task_failed"
    assert "0123456789abcdef" in answer["error"]["message"]
    assert loader.fingerprint in answer["error"]["message"]


def test_the_cleanup_gets_the_handles() -> None:
    cleaned.clear()
    handle = {"handle_type": "job", "value": {"id": 7}}
    answer, code = served(message({}, None, cleanup=[handle]))
    assert (answer["type"], code) == ("task_succeeded", 0)
    assert cleaned == [(Handle("job", {"id": 7}),)]


def test_describe_carries_the_fingerprint(capsys: pytest.CaptureFixture[str]) -> None:
    assert serve_plugin(loader, implementation=Loader(), argv=["--describe"]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["signature"] == loader.fingerprint
    assert printed["versions"] == ["1.0", "1.1"]


class Check(Outcome):
    CHANGED = 0
    UNCHANGED = 1


class CheckRun(Protocol):
    async def call(self, channel: ExtensionChannel, changed: bool) -> Check: ...


class Checker:
    async def call(self, channel: ExtensionChannel, changed: bool) -> Check:
        del channel
        return Check.CHANGED if changed else Check.UNCHANGED


def test_an_outcome_enum_plugin_names_its_member_as_a_tasks_does() -> None:
    checker = connect_plugin(CheckRun, name="chk", versions=["1.0"])
    with Dag("d"):
        checker(changed=True)
    (dag,) = registry.take_defined()
    made = the_task(dag.to_json(), "check_run")
    assert [o["name"] for o in made["outcomes"]] == ["CHANGED", "UNCHANGED"]
    assert made["output_type"] == {"type": "none"}
    sent = message({"changed": True}, checker.fingerprint)
    sent["task"]["outcomes"] = made["outcomes"]
    answer, _ = served_by(checker, Checker(), sent)
    assert answer == {"type": "task_succeeded", "output": None, "outcome": "CHANGED"}


def test_a_class_its_outcomes_dont_declare_fails_the_attempt() -> None:
    sent = message({"rows": {"count": 4}}, loader.fingerprint)
    sent["task"]["outcomes"] = [{"name": "Missing"}]
    answer, code = served(sent)
    assert (answer["type"], code) == ("task_failed", 1)
    assert "not one of its outcomes (Missing)" in answer["error"]["message"]


class BlockingCleanup(Protocol):
    async def call(self, channel: ExtensionChannel) -> int: ...
    def cleanup(self, channel: ExtensionChannel, handles: Sequence[Handle]) -> None: ...


class CleanupWithoutHandles(Protocol):
    async def call(self, channel: ExtensionChannel) -> int: ...
    async def cleanup(self, channel: ExtensionChannel) -> None: ...


def test_a_cleanup_that_isnt_one_is_refused_when_the_factory_is_made() -> None:
    with pytest.raises(TypeError, match="isn't `async`"):
        connect_plugin(BlockingCleanup, name="x", versions=["1"])
    with pytest.raises(TypeError, match="the channel and the handles"):
        connect_plugin(CleanupWithoutHandles, name="x", versions=["1"])


class Positional(Protocol):
    async def call(self, channel: ExtensionChannel, rows: Rows, /, days: int = 1) -> Rows: ...


class ByPosition:
    async def call(self, channel: ExtensionChannel, rows: Rows, /, days: int = 1) -> Rows:
        del channel
        return Rows(rows.count * days)


def test_positional_only_parameters_are_given_by_position() -> None:
    by_position = connect_plugin(Positional, name="pos", versions=["1.0"])
    sent = message({"rows": {"count": 2}, "days": 3}, by_position.fingerprint)
    sent["task"]["outcomes"] = []
    answer, code = served_by(by_position, ByPosition(), sent)
    assert (answer["output"], code) == ({"count": 6}, 0)


class Renamed(Loader):
    async def call(  # pyright: ignore[reportIncompatibleMethodOverride]
        self, channel: ExtensionChannel, rows: Rows, weeks: int = 1
    ) -> Rows | Missing:
        del channel, weeks
        return Rows(rows.count)


@dataclass(frozen=True)
class RowsV2:
    """`Rows` with a field more, of the same name: a program built against a newer interface."""

    count: int
    source: str


RowsV2.__name__ = RowsV2.__qualname__ = "Rows"


class FieldAdded(Loader):
    async def call(  # pyright: ignore[reportIncompatibleMethodOverride]
        self, channel: ExtensionChannel, rows: RowsV2, days: int = 1
    ) -> Rows | Missing:
        del channel, days
        return Rows(rows.count)


class NoCleanup:
    async def call(self, channel: ExtensionChannel, rows: Rows, days: int = 1) -> Rows | Missing:
        del channel, days
        return Rows(rows.count)


class WithoutCall:
    async def run(self, channel: ExtensionChannel, rows: Rows, days: int = 1) -> Rows:
        del channel, days
        return Rows(rows.count)


@pytest.mark.parametrize(
    ("implementation", "says"),
    [
        (Renamed(), "doesn't fit its interface"),
        (FieldAdded(), "doesn't fit its interface"),
        (NoCleanup(), "has no `cleanup`: its interface declares one"),
        (WithoutCall(), "has no `call`"),
    ],
)
def test_code_not_fitting_its_interface_is_refused_at_its_start(
    implementation: object, says: str, capsys: pytest.CaptureFixture[str]
) -> None:
    # Code not fitting is what's tested: refused at run time, as a type checker would.
    wrong = cast("PluginShape[..., Rows | Missing]", implementation)
    assert serve_plugin(loader, implementation=wrong, argv=[]) == 2
    assert says in capsys.readouterr().err


class CheckerWithCleanup(Checker):
    async def cleanup(self, channel: ExtensionChannel, handles: Sequence[Handle]) -> None:
        del channel, handles


def test_a_cleanup_its_interface_doesnt_declare_is_refused(
    capsys: pytest.CaptureFixture[str],
) -> None:
    checker = connect_plugin(CheckRun, name="chk", versions=["1.0"])
    assert serve_plugin(checker, implementation=CheckerWithCleanup(), argv=[]) == 2
    assert "its interface doesn't declare" in capsys.readouterr().err


class CallWithoutSelf(Protocol):
    async def call(channel: ExtensionChannel, x: int) -> int: ...  # pyright: ignore[reportSelfClsParameterName]  # noqa: N805


class StaticCall(Protocol):
    @staticmethod
    async def call(channel: ExtensionChannel, x: int) -> int: ...


def test_a_call_without_self_is_refused_not_read_one_parameter_short() -> None:
    with pytest.raises(TypeError, match="doesn't take `self` first"):
        connect_plugin(CallWithoutSelf, name="x", versions=["1"])
    with pytest.raises(TypeError, match="is a staticmethod"):
        connect_plugin(StaticCall, name="x", versions=["1"])  # pyright: ignore[reportArgumentType]
