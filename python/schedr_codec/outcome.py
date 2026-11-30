"""The base of a task's declared outcomes, and what an edge on one gives (decision 541).

Here, not in :mod:`schedr.outcomes`, so the codec reads outcome enums without loading
``schedr``'s DAG API; :mod:`schedr.outcomes` imports them from here.
"""

from enum import IntEnum
from typing import TYPE_CHECKING, Protocol, Self

__all__ = ["Done", "Outcome"]


class Done(Protocol):
    """What a call of a task without data gives, for type checkers: something to order.

    A task returning ``None``, an edge on an ``Outcome`` member (``check().on(Check.CHANGED)``)
    and ``.on(None)`` are typed ``Done``: ``>>`` orders them, nothing can be passed.
    """

    def __rshift__(self, other: object, /) -> object:
        """``self >> other``: ``other`` runs after it."""
        ...

    def __rrshift__(self, other: object, /) -> Done:
        """``[a, b] >> self``: it runs after the tasks in the list."""
        ...

    def __lshift__(self, other: object, /) -> object:
        """``self << other``: it runs after ``other``."""
        ...

    def __rlshift__(self, other: object, /) -> Done:
        """``[a, b] << self``: the tasks in the list run after it."""
        ...


class Outcome(IntEnum):
    """The base of a task's declared outcomes: subclass it, one member per outcome.

    For a ``command`` task each member's value is the exit code meaning it (a declared code
    is a success, any other a failure); for a Python task returning a member the values are
    ignored. One enum can serve both, so a check can move between Bash and Python without
    changing any edge::

        class Check(Outcome):
            CHANGED = 0
            UNCHANGED = 3

    In a DAG body, a call of a task returning one is typed as the enum (its output is
    ``None``): ``check().on(Check.CHANGED) >> notify``, ``react(check().outcome)``.
    """

    if TYPE_CHECKING:
        # The call is a reference at run time (an ``Output``), which has these.

        def on(self, *members: Self) -> Done:
            """The edge taken on these outcomes (see ``Output.on``)."""
            ...

        @property
        def outcome(self) -> Self:
            """The outcome itself as data, for a task taking the enum."""
            ...

        def __rshift__(self, other: object, /) -> object:  # type: ignore[override]
            """``self >> other``: ``other`` runs after it."""
            ...

        def __lshift__(self, other: object, /) -> object:  # type: ignore[override]
            """``self << other``: it runs after ``other``."""
            ...
