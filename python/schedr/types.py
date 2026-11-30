"""Types for task outputs: ``ProcessResult``, the ``Json`` alias, and size constants.

``Json`` is the bound type checkers use for ``@task`` return types; the guarantee is the
parse-time check (see archive/PROJECT.md, Output serialization).
"""

from dataclasses import dataclass
from typing import TYPE_CHECKING, Self

# `Json` and `DataclassInstance` here for their users, defined in schedr_codec (decision 541).
from schedr_codec.types import DataclassInstance, Json

__all__ = ["DataclassInstance", "GiB", "Json", "KiB", "MiB", "ProcessResult"]

KiB = 1024
"""One kibibyte, in bytes."""

MiB = 1024 * KiB
"""One mebibyte, in bytes."""

GiB = 1024 * MiB
"""One gibibyte, in bytes."""


@dataclass(frozen=True, slots=True)
class ProcessResult:
    """The output of a ``command`` or ``script`` task.

    Attributes:
        stdout: The standard output (its last part, if truncated).
        stderr: The standard error (its last part, if truncated).
        exit_code: The process's exit code.
        stdout_truncated: Whether ``stdout`` exceeded the output size limit.
        stderr_truncated: Whether ``stderr`` exceeded the output size limit.
    """

    stdout: str
    stderr: str
    exit_code: int
    stdout_truncated: bool = False
    stderr_truncated: bool = False

    if TYPE_CHECKING:
        # In a DAG body a command's output is a reference (an ``Output``), which orders.

        def __rshift__(self, other: object, /) -> object:
            """``self >> other``: ``other`` runs after the command."""
            ...

        def __rrshift__(self, other: object, /) -> Self:
            """``[a, b] >> self``: the command runs after the tasks in the list."""
            ...

        def __lshift__(self, other: object, /) -> object:
            """``self << other``: the command runs after ``other``."""
            ...

        def __rlshift__(self, other: object, /) -> Self:
            """``[a, b] << self``: the tasks in the list run after the command."""
            ...
