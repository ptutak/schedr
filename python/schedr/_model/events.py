"""What an ``EventNamed`` waits for, as DAG JSON (decisions 354 and 543)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

_NAME = re.compile(r"[A-Za-z0-9_-]+")
"""A federation's or a sender's name (decision note 57)."""

SENDER_FORMS = "`prod-eu`, `acme-eu/prod-eu`, `acme-eu/*` or `*/prod-eu`"
"""How a sender form of ``messages=`` is written, for messages."""


def validate_sender_form(text: str) -> str:
    """Checks a sender form of ``messages=`` (decision note 57).

    Args:
        text: ``prod-eu``, ``acme-eu/prod-eu``, ``acme-eu/*`` or ``*/prod-eu``.

    Returns:
        The same string.

    Raises:
        TypeError: For ``*/*`` (``Messages.TRUSTED`` says it) or any other form.
    """
    if text == "*/*":
        raise TypeError("messages: `*/*` is every verified sender: write Messages.TRUSTED")
    federation, slash, sender = text.partition("/")
    if not slash:
        valid = _NAME.fullmatch(text) is not None
    elif federation == "*":
        valid = _NAME.fullmatch(sender) is not None
    elif sender == "*":
        valid = _NAME.fullmatch(federation) is not None
    else:
        valid = _NAME.fullmatch(federation) is not None and _NAME.fullmatch(sender) is not None
    if not valid:
        raise TypeError(
            f"messages: `{text}` isn't a sender: {SENDER_FORMS} (names of ASCII letters, digits, "
            "`-` and `_`), or Messages.TRUSTED, ANYONE or OWN"
        )
    return text


@dataclass(frozen=True, slots=True)
class EventSpec:
    """Which events: a name or a prefix, and which messages from other deployments.

    Attributes:
        name: The name; or ``prefix``.
        prefix: The start of the names, ending with ``.``; or ``name``.
        messages: ``messages=`` as DAG JSON: ``"trusted"``, ``"anyone"``, ``"own"`` or
            ``{"sender": ...}`` each; ``None``: the default, ``Messages.TRUSTED``.
    """

    name: str | None = None
    prefix: str | None = None
    messages: tuple[str | dict[str, str], ...] | None = None

    @property
    def shown(self) -> str:
        """The name, or the prefix followed by ``*``, for messages and task IDs."""
        return self.name if self.name is not None else f"{self.prefix}*"

    def to_json(self) -> dict[str, Any]:
        """As DAG JSON, without a key.

        Returns:
            ``{"name": ...}`` or ``{"prefix": ...}``, with ``messages`` unless the default.
        """
        event: dict[str, Any] = (
            {"name": self.name} if self.name is not None else {"prefix": self.prefix}
        )
        if self.messages is not None:
            event["messages"] = list(self.messages)
        return event
