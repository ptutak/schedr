"""Events posted through the API: ``EventNamed`` (decision 354).

An outside system posts ``POST /api/v1/events`` (or ``schedr events post``) with a name, a key
and data. ``Dag("ship", trigger=EventNamed("payment-completed"))`` starts a run per key posted
while it is live; ``wait_for(EventNamed("payment-completed", key=dag_ctx.params.order))`` in a
run waits for the first of that key posted since the run was created.
"""

from __future__ import annotations

import enum
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING

from schedr import _build
from schedr import outcomes as _outcomes
from schedr._model import (
    EdgeKind,
    EventNamedTrigger,
    EventSpec,
    WaitForEventKind,
    validate_event_name,
    validate_event_prefix,
    validate_sender_form,
)
from schedr._model.events import SENDER_FORMS
from schedr._model.values import LiteralValue
from schedr._serialization.describe import describe
from schedr.event_triggers import MAX_KEY_BYTES, ReceivedEvent, acts_on_display
from schedr.tasks import Output
from schedr.triggers import Trigger
from schedr.types import Json

if TYPE_CHECKING:
    from schedr.outcomes import Waited


class Messages(enum.Enum):
    """Which messages from other deployments an ``EventNamed`` takes, beside sender names.

    An event posted in the DAG's own deployment is always taken (decision notes 57 and 72).
    """

    TRUSTED = "trusted"
    """Any verified sender, one whose federation a trusted postman's key proved: the default."""
    ANYONE = "anyone"
    """Unverified senders too."""
    OWN = "own"
    """Every sender of this deployment's own federation."""


type MessagesArg = Messages | str | bool | Sequence[Messages | str]
"""What ``messages=`` takes: a form, a list of them, or ``False`` (none)."""


def _messages_json(given: MessagesArg, where: str) -> tuple[str | dict[str, str], ...] | None:
    """``messages=`` as DAG JSON; ``None`` for the default, ``Messages.TRUSTED`` alone.

    Raises:
        TypeError: For ``True``, a sender form that isn't one, or what is neither.
    """
    if given is False:
        return ()
    if given is True:
        raise TypeError(f"{where}: `messages=True` says nothing: write Messages.TRUSTED or ANYONE")
    if isinstance(given, Messages | str):
        forms: list[object] = [given]
    elif isinstance(given, Sequence):
        forms = list(given)
    else:
        # An iterator would be read up once and give nothing after (agy's review of M5.4c).
        raise TypeError(
            f"{where}: `messages=` takes Messages.TRUSTED, ANYONE, OWN, a sender "
            f"({SENDER_FORMS}), a list of them or False, got {given!r}"
        )
    shown: list[str | dict[str, str]] = []
    for form in forms:
        if isinstance(form, Messages):
            shown.append(form.value)
        elif isinstance(form, str):
            try:
                shown.append({"sender": validate_sender_form(form)})
            except TypeError as error:
                raise TypeError(f"{where}: {error}") from None
        else:
            raise TypeError(
                f"{where}: `messages=` takes Messages.TRUSTED, ANYONE, OWN, a sender "
                f"({SENDER_FORMS}), a list of them or False, got {form!r}"
            )
    if shown == [Messages.TRUSTED.value]:
        return None
    return tuple(shown)


@dataclass(frozen=True, slots=True)
class EventNamed(Trigger):
    """Events of one name, or of names starting with a prefix; with ``key``, the one of that key.

    Posted through the API in the DAG's own deployment, or delivered as messages from other
    deployments (decision 543), those ``messages`` takes. As a DAG's trigger,
    ``Dag("ship", trigger=EventNamed("payment-completed"))``: each event while the DAG is live
    starts a run, one per name and key (a key seen before starts none), with the event as
    ``dag_ctx.event``, planned for when it happened. In a run,
    ``wait_for(EventNamed("payment-completed", key=dag_ctx.params.order))`` waits for the first
    event of that name and key since the run was created (one before the step began waiting
    counts).

    Attributes:
        name: The events' name: ASCII letters, digits, ``_``, ``-`` and ``.`` (separating
            non-empty segments), at most 200 bytes. Or ``prefix``.
        key: Which key ``wait_for`` waits for: a string, a run parameter, ``dag_ctx.run.id``,
            ``dag_ctx.dag_id``, ``dag_ctx.event.key`` or an upstream task's output; ``None``:
            any. A trigger takes none: every key starts a run.
        prefix: Every name starting with it: whole segments ending with ``.``
            (``"orders."`` for ``orders.paid`` and ``orders.eu.paid``). Or ``name``.
        messages: Which messages from other deployments it takes: ``Messages.TRUSTED`` (the
            default), ``Messages.ANYONE``, ``Messages.OWN``, a sender (``"prod-eu"`` of this
            deployment's federation, ``"acme-eu/prod-eu"``, ``"acme-eu/*"``, ``"*/prod-eu"``),
            a list of them, or ``False``: none, only events posted here.
    """

    name: str | None = None
    key: str | None = None
    prefix: str | None = field(default=None, kw_only=True)
    messages: MessagesArg = field(default=Messages.TRUSTED, kw_only=True)

    def __post_init__(self) -> None:
        """Checks the name or the prefix, ``messages``, and a literal key.

        Raises:
            TypeError: For both a name and a prefix or neither, a ``messages`` form that isn't
                one, or a key that is neither a string nor a reference, or one that can't be
                an event's (empty, over 1024 bytes, control characters).
        """
        if (self.name is None) == (self.prefix is None):
            raise TypeError(
                "EventNamed takes a name or a prefix, exactly one: "
                f'EventNamed("orders.paid") or EventNamed(prefix="orders."), got '
                f"name={self.name!r}, prefix={self.prefix!r}"
            )
        if self.name is not None:
            validate_event_name(self.name)
        if self.prefix is not None:
            validate_event_prefix(self.prefix)
        shown = self.name if self.name is not None else f"{self.prefix}*"
        _messages_json(self.messages, f"EventNamed `{shown}`")
        if isinstance(self.messages, list):
            # Kept as given: a list changed after would change what the DAG takes.
            object.__setattr__(self, "messages", tuple(self.messages))
        key: object = self.key
        if key is None or _build.is_reference(key):
            return
        if not isinstance(key, str):
            raise TypeError(
                f"EventNamed `{self.spec.shown}`: `key` is a string or a reference (a run "
                f"parameter, dag_ctx.run.id, an upstream output), got {key!r}"
            )
        control = acts_on_display(key)
        if not key or len(key.encode()) > MAX_KEY_BYTES or control:
            raise TypeError(
                f"EventNamed `{self.spec.shown}`: an event's key has 1 to {MAX_KEY_BYTES} bytes "
                f"and no control, line-separator or bidirectional characters, got {key[:40]!r}"
            )

    @property
    def spec(self) -> EventSpec:
        """Which events, as DAG JSON has them."""
        shown = self.name if self.name is not None else f"{self.prefix}*"
        return EventSpec(
            name=self.name,
            prefix=self.prefix,
            messages=_messages_json(self.messages, f"EventNamed `{shown}`"),
        )

    def to_model(self) -> EventNamedTrigger:
        """The trigger in DAG JSON.

        Returns:
            Its model.

        Raises:
            ValueError: For a key: a trigger starts a run for every key.
        """
        if self.key is not None:
            raise ValueError(
                f"EventNamed `{self.spec.shown}` as a trigger takes no `key`: each key starts "
                "a run (a key seen before starts none)"
            )
        return EventNamedTrigger(self.spec)


EventSelector = EventNamed
"""Another name for :class:`EventNamed` (decision note 74): it selects events, by name or by
prefix; the event it hands over is a :class:`~schedr.ReceivedEvent`."""


def _free_id(builder: _build.DagBuilder, name: str) -> str:
    base = "".join(c if c.isalnum() or c in "_-" else "_" for c in f"wait_for_{name}")
    task_id = builder.qualified(base)
    number = 1
    while task_id in builder.tasks:
        number += 1
        task_id = builder.qualified(f"{base}_{number}")
    return task_id


def wait_for_event(
    event: EventNamed, *, max_wait: timedelta | None = None, task_id: str | None = None
) -> Waited[ReceivedEvent[Json]]:
    """``wait_for(EventNamed(...))``: a step the master ends when the event comes.

    Args:
        event: Which event, and its key.
        max_wait: How long it waits; the master's ``[sensors] default_max_wait`` if not given.
        task_id: Its ID; ``wait_for_<name>``, numbered from the second on, if not given.

    Returns:
        The step's output: the event, read as its value, or ``TimedOut``.
    """
    builder = _build.require_active("wait_for")
    node = (
        builder.qualified(task_id) if task_id is not None else _free_id(builder, event.spec.shown)
    )
    upstream: list[_build.Upstream] = []
    key = None if event.key is None else _build.to_value(event.key, "EventNamed key", upstream)
    if isinstance(key, LiteralValue) and not isinstance(key.value, str):
        raise TypeError(f"EventNamed `{event.spec.shown}`: `key` is a string, got {key.value!r}")
    spec = _outcomes.OutcomeSpec(
        names=(_outcomes.SUCCESS_NAME, _outcomes.TIMED_OUT_NAME),
        timed_out=True,
        value=ReceivedEvent[Json],
    )
    builder.add_task(
        node,
        WaitForEventKind(event.spec, key),
        describe(ReceivedEvent[Json] | _outcomes.TimedOut),
        _build.TaskOptions(max_wait=max_wait),
        outcomes=spec,
        outcome_types={
            _outcomes.SUCCESS_NAME: describe(ReceivedEvent[Json]),
            _outcomes.TIMED_OUT_NAME: describe(_outcomes.TimedOut),
        },
    )
    for up, on in dict.fromkeys(upstream):
        builder.add_edge(up, node, EdgeKind.DATA, on)
    return Output(node, dag=builder)  # type: ignore[return-value]
