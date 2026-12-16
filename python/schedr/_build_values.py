"""Arguments turned into DAG JSON values and templates.

Each records the upstream outputs it references.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from typing import TYPE_CHECKING

from schedr._model import (
    ListValue,
    LiteralValue,
    MapValue,
    OutcomeRef,
    OutputRef,
    Reference,
    RefValue,
    Template,
    TemplateRef,
    TemplateValue,
    Value,
)
from schedr._serialization import CodecError, encode_any, escaped
from schedr._templates import check_in_text, is_tstring
from schedr._templates import to_template as tstring_to_template

if TYPE_CHECKING:
    from schedr._build import Upstream


def is_reference(value: object) -> bool:
    """Whether ``value`` stands for run-time data.

    Args:
        value: Any object.

    Returns:
        True for outputs and ``dag_ctx`` references.
    """
    return callable(getattr(value, "_schedr_reference", None))


def note_upstream(reference: Reference, upstream: list[Upstream]) -> None:
    """Records the upstream task of an output or outcome reference, with its condition.

    Args:
        reference: The reference.
        upstream: Receives ``(task, on)``.
    """
    if isinstance(reference, OutputRef):
        upstream.append((reference.task, tuple(reference.on)))
    elif isinstance(reference, OutcomeRef):
        upstream.append((reference.task, ()))


def templates_in(value: Value) -> list[Template]:
    """Every template inside a value, at any depth.

    Args:
        value: A DAG JSON value.

    Returns:
        The templates, in order.
    """
    if isinstance(value, TemplateValue):
        return [value.template]
    if isinstance(value, ListValue):
        return [t for item in value.items for t in templates_in(item)]
    if isinstance(value, MapValue):
        return [t for key in sorted(value.entries) for t in templates_in(value.entries[key])]
    return []


def to_value(value: object, where: str, upstream: list[Upstream]) -> Value:  # noqa: PLR0911
    """Converts an argument to a DAG JSON value.

    Args:
        value: The argument as written in the DAG file.
        where: The argument's name, for messages.
        upstream: Receives the upstream tasks whose outputs ``value`` references.

    Returns:
        The value, keeping references visible inside lists and dicts.

    Raises:
        TypeError: For a value that can't be stored (e.g. ``set``, ``Decimal``, NaN), or a
            dict with non-string keys.
    """
    if is_reference(value):
        reference: Reference = value._schedr_reference()  # type: ignore[attr-defined]
        note_upstream(reference, upstream)
        return RefValue(reference)
    if is_tstring(value):
        template = tstring_to_template(value, where)  # type: ignore[arg-type]
        for ref in template.references():
            note_upstream(ref, upstream)
        return TemplateValue(template)
    if isinstance(value, Mapping):
        items: dict[str, Value] = {}
        for key, item in value.items():
            _check_key(key, where)
            items[key] = to_value(item, f"{where}[{key!r}]", upstream)
        if all(isinstance(v, LiteralValue) for v in items.values()):
            # Escaped like an encoded dict: one beside a reference isn't encoded again (B122).
            return LiteralValue(escaped({k: v.value for k, v in items.items()}))  # type: ignore[union-attr]
        return MapValue(items)
    if isinstance(value, list | tuple):
        elements = [to_value(item, f"{where}[{i}]", upstream) for i, item in enumerate(value)]
        if all(isinstance(e, LiteralValue) for e in elements):
            plain = [e.value for e in elements]  # type: ignore[union-attr]
            return LiteralValue({"$tuple": plain} if isinstance(value, tuple) else plain)
        return ListValue(elements)
    if _hides_tstring(value):
        raise TypeError(
            f"{where}: a t-string inside a {type(value).__name__} isn't filled in (only lists, "
            "tuples and dict values are searched); convert it, e.g. a set to a list"
        )
    try:
        return LiteralValue(encode_any(value))
    except CodecError as e:
        raise TypeError(f"{where}: {e.reason}") from None


def _check_key(key: object, where: str) -> None:
    """Refuses a dict key that can't be stored (a t-string, not a ``str``, holding NUL)."""
    if is_tstring(key):
        raise TypeError(f"{where}: a t-string can't be a dictionary key")
    if not isinstance(key, str):
        raise TypeError(f"{where}: dictionary keys must be str, got {type(key).__name__}")
    if "\0" in key:
        raise TypeError(f"{where}: a key containing NUL (\\0) can't be stored: {key!r:.80}")


def to_template(value: object, where: str, upstream: list[Upstream]) -> Template:
    """Converts one command-line argument or environment value to a template.

    Args:
        value: A string, a t-string, or a reference (rendered at run time).
        where: The argument's name, for messages.
        upstream: Receives the IDs of the upstream tasks it references.

    Returns:
        The template.

    Raises:
        TypeError: For anything but a string, a t-string or a reference.
    """
    if isinstance(value, str):
        return Template([value])
    if is_reference(value):
        reference: Reference = value._schedr_reference()  # type: ignore[attr-defined]
        check_in_text(reference, where)
        note_upstream(reference, upstream)
        return Template([TemplateRef(reference)])
    if is_tstring(value):
        template = tstring_to_template(value, where)  # type: ignore[arg-type]
        for ref in template.references():
            note_upstream(ref, upstream)
        return template
    raise TypeError(
        f"{where}: expected a string, a t-string or a reference, got {type(value).__name__}"
    )


def _hides_tstring(value: object) -> bool:
    """Whether a container that isn't searched (a set, a dataclass, ...) holds a t-string."""
    if isinstance(value, set | frozenset):
        return any(is_tstring(v) or _hides_tstring(v) for v in value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return any(
            is_tstring(getattr(value, f.name)) or _hides_tstring(getattr(value, f.name))
            for f in dataclasses.fields(value)
        )
    return False
