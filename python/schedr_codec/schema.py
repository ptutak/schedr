"""The JSON Schema of a type's stored form: what :func:`schedr_codec.codec.encode` writes for it.

Public (decision 539): a service or a plugin in another language is called with arguments in
this form and answers in it, and its author generates types from these schemas. The form:

- ``bool``, ``int`` (64-bit), ``float``, ``str``, ``None`` as JSON;
- lists as arrays; dicts (``str`` keys) and TypedDicts as objects; dataclasses as objects of
  their fields, without a class name; Pydantic models as Pydantic writes them;
- tagged: ``{"$datetime": "<ISO 8601, with its offset>"}``, ``{"$date": "<ISO 8601>"}``,
  ``{"$timedelta": <whole microseconds>}``, ``{"$tuple": [...]}``;
- a dict whose only key is one of those tags (or ``$dict``) escaped as ``{"$dict": {...}}``;
- an ``Outcome`` member as its name, a ``Literal`` as its value; a union as any of its members.
"""

import dataclasses
from datetime import date, datetime, timedelta
from typing import Any, Literal, get_args, get_origin, is_typeddict

from schedr_codec import models
from schedr_codec.annotations import (
    MAPPING_ORIGINS,
    SEQUENCE_ORIGINS,
    TypeModelError,
    is_union,
    label,
    substituted,
    tuple_items,
    type_hints,
    unwrap,
)
from schedr_codec.codec import TAGS
from schedr_codec.outcome import Outcome
from schedr_codec.types import Json

type Schema = dict[str, Json]
"""A JSON Schema."""

_INTEGER: Schema = {"type": "integer", "minimum": -(2**63), "maximum": 2**64 - 1}


def _tagged(tag: str, value: Schema) -> Schema:
    return {
        "type": "object",
        "properties": {tag: value},
        "required": [tag],
        "additionalProperties": False,
    }


_TIMES: dict[object, Schema] = {
    datetime: _tagged("$datetime", {"type": "string", "format": "date-time"}),
    date: _tagged("$date", {"type": "string", "format": "date"}),
    timedelta: _tagged("$timedelta", _INTEGER),
}


def json_schema(annotation: object) -> Schema:
    """The JSON Schema of what ``annotation``'s values are stored as.

    Classes (dataclasses, TypedDicts, models) are in ``$defs``, by name, so a recursive one is
    described.

    Args:
        annotation: A type a task, a service or a plugin takes or gives.

    Returns:
        The schema (draft 2020-12).

    Raises:
        TypeModelError: For a type the codec doesn't store.
    """
    defs = _Defs()
    schema = _schema(annotation, defs)
    if defs.schemas:
        schema = {**schema, "$defs": defs.schemas}
    return {"$schema": "https://json-schema.org/draft/2020-12/schema", **schema}


def _schema(annotation: object, defs: _Defs) -> Schema:  # noqa: PLR0911, PLR0912
    annotation = unwrap(annotation)
    if annotation is Any:
        return {}
    if isinstance(annotation, type) and issubclass(annotation, Outcome):
        return {"enum": [member.name for member in annotation]}
    if annotation is None or annotation is type(None):
        return {"type": "null"}
    if is_union(annotation):
        return {"anyOf": [_schema(member, defs) for member in get_args(annotation)]}
    origin, args = get_origin(annotation), get_args(annotation)
    if origin is Literal:
        return {"enum": list(args)}
    scalar = _scalar(annotation)
    if scalar is not None:
        return scalar
    if annotation in _TIMES:
        return _TIMES[annotation]
    if origin in SEQUENCE_ORIGINS or annotation in SEQUENCE_ORIGINS:
        return {"type": "array", "items": _schema(args[0] if args else Any, defs)}
    if origin is tuple:
        items = [_schema(item, defs) for item in tuple_items(args)]
        if not items:  # `tuple[()]`: an empty `prefixItems` isn't JSON Schema
            return _tagged("$tuple", {"type": "array", "maxItems": 0})
        return _tagged("$tuple", {"type": "array", "prefixItems": items, "items": False})
    if origin in MAPPING_ORIGINS or annotation in MAPPING_ORIGINS:
        values = _schema(args[1] if args else Any, defs)
        return _escapable({"type": "object", "additionalProperties": values})
    if isinstance(annotation, type) and (is_typeddict(annotation) or models.is_model(annotation)):
        return _defined(annotation, {}, defs)
    if isinstance(annotation, type) and dataclasses.is_dataclass(annotation):
        return _defined(annotation, {}, defs)
    if isinstance(origin, type) and dataclasses.is_dataclass(origin):
        parameters = getattr(origin, "__parameters__", ())
        return _defined(origin, dict(zip(parameters, args, strict=False)), defs)
    raise TypeModelError(f"`{label(annotation)}` is not supported")


def _scalar(annotation: object) -> Schema | None:
    if annotation is bool:
        return {"type": "boolean"}
    if annotation is int:
        return dict(_INTEGER)
    if annotation is float:
        return {"type": "number"}
    if annotation is str:
        return {"type": "string"}
    return None


def _escapable(plain: Schema) -> Schema:
    """A dict's schema: as it is, or escaped when its only key reads as a tag."""
    return {"anyOf": [plain, _tagged("$dict", plain)]}


@dataclasses.dataclass
class _Defs:
    """The classes described so far: their schemas by name, and each class's name.

    Two classes of one name get a name each.
    """

    schemas: dict[str, Json] = dataclasses.field(default_factory=dict)
    names: dict[tuple[type, tuple[object, ...]], str] = dataclasses.field(default_factory=dict)

    def name_of(self, cls: type, given: dict[object, object]) -> tuple[str, bool]:
        """``cls``'s name here, and whether it is new."""
        key = (cls, tuple(given.values()))
        if key in self.names:
            return self.names[key], False
        name = cls.__name__
        if given:
            name += "[" + ", ".join(label(arg) for arg in given.values()) + "]"
        taken = set(self.names.values()) | set(self.schemas)
        if name in taken:  # another class of that name: its module tells them apart
            name = f"{cls.__module__}.{name}"
        self.names[key] = name
        return name, True


def _defined(cls: type, given: dict[object, object], defs: _Defs) -> Schema:
    """A class's schema, kept once in ``defs`` and referred to."""
    # A generic class's parameters filled as `encode` fills them: a missing one its default.
    parameters = getattr(cls, "__parameters__", ())
    name, new = defs.name_of(cls, given)
    reference: Schema = {"$ref": f"#/$defs/{name}"}
    if not new:
        return reference
    defs.schemas[name] = {}  # placed first: a recursive field refers to it
    if models.is_model(cls):
        made = models.schema(cls, "output")
        nested = made.pop("$defs", {})
        if isinstance(nested, dict):
            for key, value in nested.items():
                defs.schemas[key] = _escaping_dicts(value)
        defs.schemas[name] = _escaping_dicts(made)
        return reference
    hints = type_hints(cls, f"`{cls.__name__}`")
    if parameters:
        hints = {key: substituted(hint, given) for key, hint in hints.items()}
    if is_typeddict(cls):
        required = set(getattr(cls, "__required_keys__", frozenset()))
        body: Schema = {
            "type": "object",
            "properties": {key: _schema(hint, defs) for key, hint in hints.items()},
            "required": sorted(required),
            "additionalProperties": False,
        }
        # Escaped by `encode` when its only key is a tag: one it can hold alone.
        alone = any(key in TAGS and required <= {key} for key in hints)
        defs.schemas[name] = _escapable(body) if alone else body
        return reference
    fields = dataclasses.fields(cls)
    defs.schemas[name] = {
        "type": "object",
        "properties": {f.name: _schema(hints[f.name], defs) for f in fields},
        # Every field is stored, a default one too.
        "required": [f.name for f in fields],
        "additionalProperties": False,
    }
    return reference


def _escaping_dicts(schema: Json) -> Json:
    """A model's schema with each object holding any keys escapable.

    As `encode` escapes a model's dumped dicts; a model's own keys are its fields.
    """
    if isinstance(schema, list):
        return [_escaping_dicts(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    walked: Schema = {key: _escaping_dicts(value) for key, value in schema.items()}
    open_keys = walked.get("type") == "object" and walked.get("additionalProperties") not in (
        None,
        False,
    )
    return _escapable(walked) if open_keys else walked


def arguments_schema(parameters: dict[str, tuple[object, bool]], returns: object) -> Schema:
    """The schemas of a call's arguments, an object by name, and of its result, sharing ``$defs``.

    Args:
        parameters: Each parameter's annotation and whether it has a default (then it may be
            left out).
        returns: The return annotation.

    Returns:
        ``{"arguments": ..., "returns": ..., "$defs": ...}``.

    Raises:
        TypeModelError: For a type the codec doesn't store.
    """
    defs = _Defs()
    arguments: Schema = {
        "type": "object",
        "properties": {name: _schema(hint, defs) for name, (hint, _) in parameters.items()},
        "required": [name for name, (_, default) in parameters.items() if not default],
        "additionalProperties": False,
    }
    result: Schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "arguments": arguments,
        "returns": _schema(returns, defs),
    }
    if defs.schemas:
        result["$defs"] = defs.schemas
    return result
