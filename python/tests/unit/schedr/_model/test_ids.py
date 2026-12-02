import re

import pytest

from schedr._model.ids import (
    MAX_EVENT_NAME_LEN,
    MAX_ID_LEN,
    IdError,
    validate_dag_id,
    validate_event_name,
    validate_task_id,
)


@pytest.mark.parametrize(
    "value", ["sync_customers", "etl-repo:team_a/schedr.toml#report_daily", "a.b-c_D9"]
)
def test_valid_dag_ids_are_returned(value: str) -> None:
    assert validate_dag_id(value) == value


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("", "DAG ID is empty"),
        ("with space", "DAG ID `with space` contains ` `"),
        ("ünicode", "contains `ü`"),
        ("a" * (MAX_ID_LEN + 1), f"is longer than {MAX_ID_LEN} bytes"),
    ],
)
def test_invalid_dag_ids_are_rejected(value: str, message: str) -> None:
    with pytest.raises(IdError, match=message):
        validate_dag_id(value)


def test_the_length_limit_counts_utf8_bytes() -> None:
    assert validate_dag_id("a" * MAX_ID_LEN)
    with pytest.raises(IdError, match="longer than"):
        validate_task_id("é" * 126)


@pytest.mark.parametrize("value", ["extract", "group.extract", "outer.inner.load-2"])
def test_valid_task_ids_are_returned(value: str) -> None:
    assert validate_task_id(value) == value


@pytest.mark.parametrize("value", [".extract", "extract.", "group..extract"])
def test_task_ids_with_empty_parts_are_rejected(value: str) -> None:
    with pytest.raises(IdError, match="empty group or task name"):
        validate_task_id(value)


@pytest.mark.parametrize("value", ["a:b", "a/b", "a#b"])
def test_task_ids_reject_dag_only_characters(value: str) -> None:
    with pytest.raises(IdError, match=re.escape("allowed are ASCII letters, digits and `_ . -`")):
        validate_task_id(value)


def test_empty_task_id_is_rejected() -> None:
    with pytest.raises(IdError, match="task ID is empty"):
        validate_task_id("")


def test_id_error_is_a_value_error() -> None:
    assert issubclass(IdError, ValueError)


@pytest.mark.parametrize("value", [".", ".."])
def test_a_dag_id_isnt_a_url_dot_segment(value: str) -> None:
    # Decision 127 (B139): URL parsing removes such a segment, so the API couldn't name it.
    with pytest.raises(IdError, match="can't be addressed"):
        validate_dag_id(value)
    assert validate_dag_id("...") == "..."


@pytest.mark.parametrize(
    "value", ["orders", "orders.paid", "a.b.c", "----", "__x--y__", "Order_7-x.Paid"]
)
def test_valid_event_names_are_returned(value: str) -> None:
    # Decision note 60: `-` and `_` repeat and stand anywhere; only `.` separates segments.
    assert validate_event_name(value) == value


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("", "event name is empty"),
        (
            "orders:paid",
            "event name `orders:paid` contains `:`; allowed are ASCII letters, digits and `_ . -`",
        ),
        ("team/orders", "contains `/`"),
        ("orders#1", "contains `#`"),
        ("zamówienie", "contains `ó`"),
        ("a" * (MAX_EVENT_NAME_LEN + 1), f"is longer than {MAX_EVENT_NAME_LEN} bytes"),
    ],
)
def test_invalid_event_names_are_rejected(value: str, message: str) -> None:
    with pytest.raises(IdError, match=re.escape(message)):
        validate_event_name(value)


@pytest.mark.parametrize("value", [".", "..", ".orders", "orders.", "orders..paid"])
def test_an_event_name_with_an_empty_segment_is_rejected(value: str) -> None:
    with pytest.raises(IdError, match=re.escape(f"event name `{value}` has an empty segment")):
        validate_event_name(value)


def test_an_event_name_takes_at_most_200_bytes() -> None:
    assert MAX_EVENT_NAME_LEN == 200
    assert validate_event_name("a" * MAX_EVENT_NAME_LEN)
    with pytest.raises(IdError, match="longer than 200 bytes"):
        validate_event_name("a" * (MAX_EVENT_NAME_LEN + 1))
    # The same order as Rust: the length (bytes) before the characters.
    with pytest.raises(IdError, match="longer than 200 bytes"):
        validate_event_name("ó" * 101)
