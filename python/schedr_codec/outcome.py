"""The base of a task's declared outcomes, and what an edge on one gives (decision 541).

Here, not in :mod:`schedr.outcomes`, so the codec reads outcome enums without loading
``schedr``'s DAG API; :mod:`schedr.outcomes` imports them from here. ``Data`` too: an
extension's interface module declares its outcome classes without loading ``schedr`` in each of
its plugin's attempts.
"""

import dataclasses
from enum import IntEnum
from typing import TYPE_CHECKING, Any, Protocol, Self, dataclass_transform, overload

__all__ = ["Data", "Done", "Outcome"]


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


_DATACLASS_OPTIONS = frozenset({"frozen", "eq", "order", "kw_only", "unsafe_hash", "repr"})


@dataclass_transform()
class Data:
    """The base of outcome classes: a subclass is a dataclass, and type checkers see ``.on``.

    ``class Rows(Data, frozen=True): rows: list[Row]`` is what ``@dataclass(frozen=True)``
    would make, with nothing else at run time. Type checkers read a call of a task returning
    ``Rows | Unavailable`` as that union, so ``.on(Rows)`` (typed ``Rows``) and ``>>`` must
    come from the class: ``Data`` declares them for type checkers only. Dataclass options
    are class keywords (``frozen``, ``eq``, ``order``, ``kw_only``, ``unsafe_hash``,
    ``repr``); ``slots`` isn't one (it makes a new class).

    Ordinary data (not an outcome) stays a plain ``@dataclass``.
    """

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Makes the subclass a dataclass with the given options.

        Raises:
            TypeError: For an option that isn't a dataclass option this base takes.
        """
        options = {k: kwargs.pop(k) for k in list(kwargs) if k in _DATACLASS_OPTIONS}
        unknown = sorted(kwargs)
        if unknown:
            raise TypeError(
                f"`{cls.__name__}(Data, ...)`: unknown option(s) {', '.join(unknown)}; Data "
                f"takes the dataclass options {', '.join(sorted(_DATACLASS_OPTIONS))}"
            )
        super().__init_subclass__()
        dataclasses.dataclass(cls, **options)

    if TYPE_CHECKING:
        # The call is a reference at run time (an ``Output``), which has these.

        @overload
        def on[U](self, kind: type[U], /) -> U: ...
        @overload
        def on[U, V](self, kind: type[U], other: type[V], /) -> U | V: ...
        @overload
        def on(self, kind: None, /) -> Done: ...
        def on(self, *kinds: object) -> object:
            """Narrows to some of the task's outcome classes (see ``Output.on``)."""
            ...

        def __rshift__(self, other: object, /) -> object:
            """``self >> other``: ``other`` runs after it."""
            ...

        def __rrshift__(self, other: object, /) -> Self:
            """``[a, b] >> self``: it runs after the tasks in the list."""
            ...

        def __lshift__(self, other: object, /) -> object:
            """``self << other``: it runs after ``other``."""
            ...

        def __rlshift__(self, other: object, /) -> Self:
            """``[a, b] << self``: the tasks in the list run after it."""
            ...
