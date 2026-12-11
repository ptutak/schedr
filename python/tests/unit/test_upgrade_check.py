"""The upgrade check's own logic: which release it upgrades from, what counts as filled or lost."""

from __future__ import annotations

import importlib.util
import sys
from functools import lru_cache
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[3]


@lru_cache(maxsize=1)
def upgrade() -> ModuleType:
    """Load scripts/upgrade_check.py."""
    path = ROOT / "scripts" / "upgrade_check.py"
    spec = importlib.util.spec_from_file_location("upgrade_check", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    ("released", "current", "expected"),
    [
        # Between releases the tree says the last one: its new migrations tested from it.
        (["0.1.0", "1.0.0"], "1.0.0", "1.0.0"),
        # At a release commit: the one before.
        (["0.1.0", "1.0.0"], "1.1.0", "1.0.0"),
        # Pre-releases and later versions are never the base.
        (["1.0.0", "1.1.0rc1", "1.2.0"], "1.1.0", "1.0.0"),
        (["1.0.0", "1.0.10", "1.0.9"], "1.1.0", "1.0.10"),
    ],
)
def test_the_release_upgraded_from_is_the_newest_final_at_or_below_the_tree(
    released: list[str], current: str, expected: str
) -> None:
    assert upgrade().previous_release(released, current) == expected


def test_no_release_to_upgrade_from_is_an_error() -> None:
    with pytest.raises(ValueError, match=r"no release at or below 1\.0\.0"):
        upgrade().previous_release(["1.1.0", "2.0.0rc1"], "1.0.0")


def test_the_trees_version_is_the_workspaces_with_an_rc_dropped() -> None:
    cargo = (
        '[package]\nversion = "9.9.9"\n\n'
        '[workspace.package]\nedition = "2024"\nversion = "1.1.0-rc1"\n'
    )
    assert upgrade().tree_version(cargo) == "1.1.0"


def test_an_empty_table_is_missing_unless_excused_and_sqlxs_own_never_counts() -> None:
    counts = {"runs": 2, "events": 0, "masters": 0, "_sqlx_migrations": 0}
    assert upgrade().missing_tables(counts, {}) == ["events", "masters"]
    assert upgrade().missing_tables(counts, {"masters": "why"}) == ["events"]


def test_a_table_gone_or_losing_a_row_or_a_column_loses_data_unless_excused() -> None:
    before = {
        "runs": (["id", "state"], [(1, "success"), (2, "failed")]),
        "events": (["id"], [(1,), (2,)]),
        "secrets": (["path"], [("etl/db",)]),
        "outputs": (["id", "value"], [(1, "3")]),
    }
    after = {
        "runs": (["id", "state"], [(1, "success")]),
        "events": (["id"], [(1,), (2,)]),
        "outputs": (["id"], [(1,)]),
    }
    assert upgrade().lost_rows(before, after, {}) == {
        "runs": "1 of 2 rows gone or changed",
        "secrets": "the table is gone",
        "outputs": "columns gone: value",
    }
    assert set(upgrade().lost_rows(before, after, {"runs": "why", "outputs": "why"})) == {"secrets"}


def test_a_changed_value_is_lost_but_added_rows_and_columns_are_not() -> None:
    before = {"outputs": (["id", "value"], [(1, '{"a": 1}'), (1, '{"a": 1}')])}
    changed = {"outputs": (["id", "value"], [(1, '{"a": 1}'), (1, "null")])}
    grown = {
        "outputs": (
            ["note", "id", "value"],
            [("x", 1, '{"a": 1}'), ("y", 1, '{"a": 1}'), ("z", 2, "2")],
        )
    }
    assert upgrade().lost_rows(before, changed, {}) == {"outputs": "1 of 2 rows gone or changed"}
    assert upgrade().lost_rows(before, grown, {}) == {}


def test_a_column_named_as_corrected_may_change_and_the_rest_of_the_row_may_not() -> None:
    """The upgrade check of M5.4c's migration (2026-12-03): `db migrate` names a trigger
    function's event and clears its stored look; the row's other columns stay compared."""
    before = {"dag_triggers": (["dag_id", "event_name", "next_fire_at"], [("a", None, "9999")])}
    corrected = {"dag_triggers": (["dag_id", "event_name", "next_fire_at"], [("a", "paid", None)])}
    renamed = {"dag_triggers": (["dag_id", "event_name", "next_fire_at"], [("b", "paid", None)])}
    allowed = {"dag_triggers": {"event_name": "why", "next_fire_at": "why"}}
    assert upgrade().lost_rows(before, corrected, {}) == {
        "dag_triggers": "1 of 1 rows gone or changed"
    }
    assert upgrade().lost_rows(before, corrected, {}, allowed) == {}
    assert upgrade().lost_rows(before, renamed, {}, allowed) == {
        "dag_triggers": "1 of 1 rows gone or changed"
    }
    gone = {"dag_triggers": (["dag_id", "next_fire_at"], [("a", None)])}
    assert upgrade().lost_rows(before, gone, {}, allowed) == {
        "dag_triggers": "columns gone: event_name"
    }


def test_json_and_bytes_compare_as_values() -> None:
    comparable = upgrade().comparable
    assert comparable({"b": 1, "a": [2]}) == comparable({"a": [2], "b": 1})
    assert comparable(memoryview(b"ab")) == b"ab"
    assert comparable(3) == 3


def test_the_lists_of_excused_tables_say_why() -> None:
    for excused in (upgrade().NOT_FILLED, upgrade().NOT_KEPT, *upgrade().CHANGED_COLUMNS.values()):
        assert all(reason.strip() for reason in excused.values())


def test_the_extension_part_is_there_from_the_release_that_has_extensions() -> None:
    check, python, examples = upgrade(), Path("/old/python"), Path("/old/examples")
    assert "upgrade_extension" not in check.triggered("1.1.0")
    assert "upgrade_extension.py" not in check.own_dags("1.1.0")
    assert check.extension_env("1.1.0", examples, python) == {}
    for release in ("1.2.0", "1.10.0"):
        assert "upgrade_extension" in check.triggered(release)
        assert "upgrade_extension.py" in check.own_dags(release)
        assert check.extension_env(release, examples, python) == {
            "SCHEDR_CONFIG__EXTENSIONS__DUMMY__COMMAND": (
                '["/old/python", "/old/examples/extensions/dummy/schedr-ext-dummy"]'
            ),
            "SCHEDR_CONFIG__EXTENSIONS__DUMMY__VERSIONS": '["1.0"]',
        }


def test_the_messages_part_is_there_from_the_release_that_sends_messages() -> None:
    # B327: 1.4.0's migration made the messages' tables, which only a sent message and a
    # postman's fetch and report fill.
    check, token = upgrade(), Path("/work/postman-token")
    assert check.messages_env("1.3.0", 9000, token) == {}
    assert not check.has_messages("1.3.0")
    for release in ("1.4.0", "1.10.0"):
        assert check.has_messages(release)
        assert check.messages_env(release, 9000, token) == {
            "SCHEDR_CONFIG__MESSAGES__SENDER": "upgrade",
            "SCHEDR_CONFIG__WEBSERVER__MAILBOX_PORT": "9000",
            "SCHEDR_CONFIG__WEBSERVER__MAILBOX_TOKEN_FILE": "/work/postman-token",
        }


def test_the_parcels_part_is_there_from_the_release_that_sends_parcels() -> None:
    # 1.5.0's migration made the Parcels' tables, which only a Parcel sent, carried to a depot
    # a DAG reads and receipted fill.
    check = upgrade()
    assert not check.has_parcels("1.4.0")
    assert check.has_parcels("1.5.0")
    assert check.has_parcels("1.10.0")


def test_a_carried_parcel_is_delivered_from_a_reader_s_sender_and_receipted_by_its_addressee(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    check = upgrade()
    calls: list[tuple[str, str, object]] = []
    answers = {
        "/parcels/in": {"answers": [{"id": "p1", "said": "delivered"}]},
        "/parcels/receipts": {"kept": [True]},
    }

    def call(_mailbox: str, _token: str, method: str, path: str, body: object = None) -> object:
        calls.append((method, path, body))
        return answers[path]

    monkeypatch.setattr(check, "mailbox_call", call)
    item = {
        "kind": "parcel",
        "id": "p1",
        "to_federation": "upgrade",
        "to_sender": "upgrade",
        "depot": "orders",
        "deadline": "2026-12-12T00:00:00Z",
    }
    check.carried_parcels("http://mailbox", "token", {"sender": "upgrade", "items": [item]})
    (_, _, delivery), (_, _, receipts) = calls
    assert delivery == {
        "items": [
            {
                "kind": "parcel",
                "id": "p1",
                "depot": "orders",
                "deadline": "2026-12-12T00:00:00Z",
                "federation": "acme-us",
                "sender": "upgrade",
            }
        ]
    }
    assert isinstance(receipts, dict)
    (receipt,) = receipts["receipts"]
    assert (receipt["parcel_id"], receipt["said"]) == ("p1", "delivered")
    assert (receipt["federation"], receipt["sender"]) == ("upgrade", "upgrade")


@pytest.mark.parametrize(
    ("batch", "delivered", "kept"),
    [
        ({"items": []}, "delivered", True),
        ({"items": [{"id": "p1"}]}, "not_here", True),
        ({"items": [{"id": "p1"}]}, "delivered", False),
    ],
)
def test_a_parcel_not_carried_stored_or_receipted_is_an_error(
    monkeypatch: pytest.MonkeyPatch, batch: dict[str, object], delivered: str, kept: bool
) -> None:
    check = upgrade()
    answers = {
        "/parcels/in": {"answers": [{"id": "p1", "said": delivered}]},
        "/parcels/receipts": {"kept": [kept]},
    }
    monkeypatch.setattr(check, "mailbox_call", lambda *a, **_: answers[a[3]])
    with pytest.raises(RuntimeError):
        check.carried_parcels("http://mailbox", "token", batch)
