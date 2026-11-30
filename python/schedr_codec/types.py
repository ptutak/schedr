"""What a task's value may be, for type checkers (decision 541).

Here, not in :mod:`schedr.types`, so the codec reads them without loading ``schedr``'s DAG API;
:mod:`schedr.types` imports them from here.
"""

from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta
from typing import Any, ClassVar, Protocol

__all__ = ["DataclassInstance", "Json"]


class DataclassInstance(Protocol):
    """Any dataclass instance (for type checkers)."""

    __dataclass_fields__: ClassVar[dict[str, Any]]


type Json = (
    bool
    | int
    | float
    | str
    | datetime
    | date
    | timedelta
    | Sequence[Json]
    | Mapping[str, object]
    | DataclassInstance
    | None
)
"""What a ``@task`` may return, for type checkers.

``Sequence`` and ``Mapping`` (not ``list`` / ``dict``, which are invariant) accept e.g.
``list[int]``; ``Mapping[str, object]`` accepts ``TypedDict`` classes, whose values the type
checker can't check (the parse-time check does).
"""
