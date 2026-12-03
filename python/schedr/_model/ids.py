"""DAG IDs, task IDs and event names, validated as ``schedr-model`` does (``ids.rs``)."""

import re

MAX_ID_LEN = 250
"""The longest allowed identifier, in bytes (UTF-8)."""

MAX_EVENT_NAME_LEN = 200
"""The longest allowed event name, in bytes (decision note 60): its first segment is a Kafka topic
and the bus-prefixed name a RabbitMQ routing key."""

_DAG_ID_CHARS = re.compile(r"[A-Za-z0-9_.:/#-]")
_TASK_ID_CHARS = re.compile(r"[A-Za-z0-9_.-]")
_DAG_ID_ALLOWED = "ASCII letters, digits and `_ . - : / #`"
_TASK_ID_ALLOWED = "ASCII letters, digits and `_ . -`"
_EVENT_NAME_ALLOWED = _TASK_ID_ALLOWED


class IdError(ValueError):
    """An identifier that isn't valid; the message says why."""


def _check(
    kind: str, value: str, chars: re.Pattern[str], allowed: str, max_len: int = MAX_ID_LEN
) -> None:
    if not value:
        raise IdError(f"{kind} is empty")
    if len(value.encode()) > max_len:
        raise IdError(f"{kind} `{value}` is longer than {max_len} bytes")
    for ch in value:
        if not chars.fullmatch(ch):
            raise IdError(f"{kind} `{value}` contains `{ch}`; allowed are {allowed}")


def validate_dag_id(value: str) -> str:
    """Validates a DAG ID.

    Args:
        value: A native DAG's ID, or a standalone job's reference
            (``etl-repo:team_a/schedr.toml#report_daily``).

    Returns:
        The same string, so the call can be used inline.

    Raises:
        IdError: If it is empty, too long, contains a character that isn't allowed, or is
            ``.`` or ``..`` (a URL couldn't name it).
    """
    _check("DAG ID", value, _DAG_ID_CHARS, _DAG_ID_ALLOWED)
    if value in (".", ".."):
        raise IdError(
            f"DAG ID `{value}` can't be addressed: `.` and `..` mean the current and parent "
            "paths in a URL"
        )
    return value


def validate_task_id(value: str) -> str:
    """Validates a task ID (``task`` or ``group.task``).

    Args:
        value: The task ID.

    Returns:
        The same string, so the call can be used inline.

    Raises:
        IdError: If it is empty, too long, contains a character that isn't allowed, or has an
            empty part around a ``.``.
    """
    _check("task ID", value, _TASK_ID_CHARS, _TASK_ID_ALLOWED)
    if any(part == "" for part in value.split(".")):
        raise IdError(f"task ID `{value}` has an empty group or task name around `.`")
    return value


def validate_event_name(value: str) -> str:
    """Validates an event name: posted, waited for or sent as a message (decision note 60).

    ASCII letters, digits, ``_``, ``-`` and ``.``, at most 200 bytes; ``.`` separates segments,
    none of which may be empty. One rule for every name, so any event can go on a bus as it is.

    Args:
        value: The event name (``orders.paid``).

    Returns:
        The same string, so the call can be used inline.

    Raises:
        IdError: If it is empty, too long, contains a character that isn't allowed, starts or
            ends with ``.``, or holds ``..``.
    """
    _check("event name", value, _TASK_ID_CHARS, _EVENT_NAME_ALLOWED, MAX_EVENT_NAME_LEN)
    if any(part == "" for part in value.split(".")):
        raise IdError(
            f"event name `{value}` has an empty segment: `.` separates segments, so it can't "
            f"start or end with `.` or hold `..`; allowed are {_EVENT_NAME_ALLOWED}"
        )
    return value


def validate_event_prefix(value: str) -> str:
    """Validates an event prefix (decision note 72): whole segments of a name, ending with ``.``.

    Args:
        value: The prefix, ``orders.`` or ``orders.eu.``.

    Returns:
        The same string, so the call can be used inline.

    Raises:
        IdError: If it doesn't end with ``.``, or what is before the ``.`` isn't an event name.
    """
    if not value.endswith("."):
        raise IdError(
            f"event prefix `{value}` doesn't end with `.`: a prefix is whole segments of a name "
            "(`orders.` for `orders.paid`)"
        )
    validate_event_name(value[:-1])
    return value
