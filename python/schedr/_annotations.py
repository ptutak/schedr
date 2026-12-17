"""The annotations of a message, a Parcel or a reply (decision 556), checked as the API does."""

from collections.abc import Mapping
from typing import Final

from schedr._model import validate_event_name

MAX_ANNOTATIONS: Final = 32
"""The most annotations a Parcel carries (decision 556)."""

MAX_ANNOTATION_BYTES: Final = 1024
"""The most bytes an annotation's value takes."""


def annotations_problem(given: object) -> str | None:
    """Why these aren't annotations (decision 556), as the API says it; none if they are.

    Args:
        given: What was given as them.

    Returns:
        What is wrong, naming the annotation and the limit, or ``None``.
    """
    if not isinstance(given, Mapping):
        return f"annotations are a mapping of names to texts, got {given!r}"
    if len(given) > MAX_ANNOTATIONS:
        return f"{len(given)} annotations, over the {MAX_ANNOTATIONS} allowed"
    problems = (_annotation_problem(name, value) for name, value in given.items())
    return next((problem for problem in problems if problem is not None), None)


def _annotation_problem(name: object, value: object) -> str | None:
    """Why ``value`` isn't the annotation ``name``; none if it is."""
    if not isinstance(name, str):
        return f"annotation `{name}`: its name is a string, got {name!r}"
    try:
        validate_event_name(name)
    except (TypeError, ValueError) as error:
        return f"annotation `{name}`: {error}"
    if not isinstance(value, str):
        return f"annotation `{name}` is a string or a reference, got {value!r}"
    if (size := len(value.encode())) > MAX_ANNOTATION_BYTES:
        return (
            f"annotation `{name}`: its value is {size} bytes, over the "
            f"{MAX_ANNOTATION_BYTES} allowed"
        )
    return f"annotation `{name}`: text containing NUL can't be stored" if "\0" in value else None
