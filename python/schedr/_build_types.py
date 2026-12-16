"""The types a DAG's values and references have, and the checks that they fit where they go."""

from __future__ import annotations

import dataclasses
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, get_args, get_origin, is_typeddict

from schedr._model import (
    DagCtxField,
    DagCtxRef,
    DictType,
    ListType,
    ListValue,
    LiteralType,
    LiteralValue,
    MapValue,
    ModelType,
    OutcomeRef,
    OutputRef,
    ParamRef,
    Reference,
    RefValue,
    ScalarType,
    SecretRef,
    Template,
    TemplateRef,
    TemplateValue,
    TypeDesc,
    UnionType,
    Value,
)
from schedr._serialization import (
    CodecError,
    TypeModelError,
    assignment_problem,
    decode,
    describe,
    follow_path,
    schemas,
    type_name,
)
from schedr_codec.annotations import (
    MAPPING_ORIGINS,
    SEQUENCE_ORIGINS,
    is_union,
    label,
    shaped_members,
    tuple_items,
    type_hints,
    unwrap,
)
from schedr_codec.models import is_model

if TYPE_CHECKING:
    from schedr._build import DagBuilder


def typed_references(value: Value, expected: TypeDesc) -> list[tuple[Reference, TypeDesc]]:
    """The references inside a value, each with the type expected there.

    Args:
        value: A DAG JSON value.
        expected: The type it is passed as.

    Returns:
        The references at any depth, in order, with the type of the place each one fills (an
        element's type from its container's; ``Any`` where that can't be told).
    """
    match value:
        case RefValue(reference=reference):
            return [(reference, expected)]
        case ListValue(items=items):
            return [
                found
                for index, item in enumerate(items)
                for found in typed_references(item, _element_type(expected, index, "a list"))
            ]
        case MapValue(entries=entries):
            return [
                found
                for key in sorted(entries)
                for found in typed_references(entries[key], _element_type(expected, key, "a dict"))
            ]
    return []


def typed_templates(value: Value, expected: TypeDesc, where: str) -> list[tuple[str, TypeDesc]]:
    """The t-strings inside a value, each with where it is and the type expected there (B109).

    Args:
        value: A DAG JSON value.
        expected: The type it is passed as.
        where: The argument's name, for messages.

    Returns:
        Each t-string's place (``where[0]['k']``) and type, at any depth.
    """
    match value:
        case TemplateValue():
            return [(where, expected)]
        case ListValue(items=items):
            return [
                found
                for index, item in enumerate(items)
                for found in typed_templates(
                    item, _element_type(expected, index, "a list"), f"{where}[{index}]"
                )
            ]
        case MapValue(entries=entries):
            return [
                found
                for key in sorted(entries)
                for found in typed_templates(
                    entries[key], _element_type(expected, key, "a dict"), f"{where}[{key!r}]"
                )
            ]
    return []


def _element_type(container: TypeDesc, step: str | int, written: str) -> TypeDesc:
    """The type of one element of a container type (of each form a union allows).

    Raises:
        TypeError: When the type has no such element: the container written (``written``)
            can't be a value of it, e.g. a list where a model is expected.
    """
    variants = container.variants if isinstance(container, UnionType) else (container,)
    found = [t for v in variants if (t := follow_path(v, (step,))) is not None]
    if not found:
        raise TypeError(f"expects `{type_name(container)}`, but gets {written}")
    return found[0] if len(found) == 1 else UnionType(tuple(found))


def check_literals(value: Value, annotation: object, where: str) -> None:
    """Checks the literals inside a list or dict that also holds references (B27).

    A container of literals only is encoded against the parameter's type when it is
    converted; one mixing in references keeps its literals as they are, so each is checked
    here against its element's annotation, as stored data is when a task decodes it.

    Args:
        value: The converted argument.
        annotation: The parameter's annotation.
        where: The argument, for messages.

    Raises:
        TypeError: For a literal that isn't a value of its element's type.
    """
    match value:
        case ListValue(items=items):
            children: list[tuple[str | int, Value]] = list(enumerate(items))
        case MapValue(entries=entries):
            children = sorted(entries.items())
        case _:
            return
    for step, child in children:
        element = _element_annotation(annotation, step)
        if isinstance(child, LiteralValue):
            if element is not Any:
                try:
                    decode(child.value, element)
                except CodecError as e:
                    raise TypeError(f"{where}[{step!r}]: {e.reason}") from None
        else:
            check_literals(child, element, f"{where}[{step!r}]")


def check_fits(builder: DagBuilder | None, value: Value, annotation: object, where: str) -> None:
    """Checks that a list or dict holding references fits its parameter's type as a whole.

    The checks of each element (references, literals, t-strings) take a union's element types
    together; this one asks that the whole value fit one member (B111), with a model's,
    dataclass's or ``TypedDict``'s required keys present and no unknown ones (B112), as the
    task builds it.

    Args:
        builder: The DAG being defined (for upstream output types); ``None`` for a
            connection's values, outside any DAG.
        value: The converted argument.
        annotation: The parameter's annotation.
        where: The argument, for messages.

    Raises:
        TypeError: When it fits no form of the type.
    """
    if isinstance(value, ListValue | MapValue):
        problem = _misfit(builder, value, annotation, where)
        if problem is not None:
            raise TypeError(f"{where}: {problem}")


def _misfit(builder: DagBuilder | None, value: Value, annotation: object, where: str) -> str | None:  # noqa: PLR0911
    """Why ``value`` isn't a value of ``annotation`` (see :func:`check_fits`), else ``None``."""
    annotation = unwrap(annotation)
    if annotation is Any or annotation is object:
        return None
    match value:
        case LiteralValue(value=literal):
            try:
                decode(literal, annotation)
            except CodecError as e:
                return e.reason
            return None
        case RefValue(reference=reference):
            return _reference_misfit(builder, reference, annotation, where)
        case TemplateValue():
            return _place_misfit(ScalarType("str"), annotation, "a t-string")
        case ListValue() | MapValue():
            if not is_union(annotation):
                return _container_misfit(builder, value, annotation, where)
            shape = list if isinstance(value, ListValue) else dict
            members = shaped_members(annotation, shape)
            problems = [_container_misfit(builder, value, m, where) for m in members]
            if any(problem is None for problem in problems):
                return None
            first = f": {problems[0]}" if problems else ""
            return f"a {shape.__name__} that fits no form of `{label(annotation)}`{first}"
    return None


def _reference_misfit(
    builder: DagBuilder | None, reference: Reference, annotation: object, where: str
) -> str | None:
    """Why a reference's data can't fill a place of type ``annotation``, else ``None``."""
    produced = reference_type(builder, reference, where)
    return _place_misfit(produced, annotation, f"`{reference_label(reference)}`")


def _place_misfit(produced: TypeDesc, annotation: object, what: str) -> str | None:
    """Why ``what``, of type ``produced``, can't fill a place of type ``annotation``."""
    try:
        expected = describe(annotation, "input")
    except TypeModelError:
        return None  # described, and refused, where the parameter is
    problem = assignment_problem(produced, expected)
    if problem is None:
        return None
    reason = f": {problem}" if problem else ""
    return f"expects `{type_name(expected)}`, but {what} is `{type_name(produced)}`{reason}"


def _container_misfit(  # noqa: PLR0911
    builder: DagBuilder | None, value: ListValue | MapValue, annotation: object, where: str
) -> str | None:
    """Why a written list or dict isn't a value of ``annotation`` (no union), else ``None``."""
    annotation = unwrap(annotation)
    if annotation is Any or annotation is object:
        return None
    origin, args = get_origin(annotation), get_args(annotation)
    if isinstance(value, ListValue):
        if origin is tuple:
            types_ = tuple_items(args)
            if len(types_) != len(value.items):
                return f"expects a tuple of {len(types_)}, but gets {len(value.items)} values"
            pairs = list(zip(value.items, types_, strict=True))
        elif origin in SEQUENCE_ORIGINS or annotation in SEQUENCE_ORIGINS:
            item = args[0] if args else Any
            pairs = [(v, item) for v in value.items]
        else:
            return f"expects `{label(annotation)}`, but gets a list"
        return _first_misfit(builder, pairs, where)
    if origin in MAPPING_ORIGINS or annotation in MAPPING_ORIGINS:
        item = args[1] if len(args) == 2 else Any  # noqa: PLR2004
        return _first_misfit(builder, [(v, item) for v in value.entries.values()], where)
    keys = _record_keys(annotation)
    if keys is None:
        return f"expects `{label(annotation)}`, but gets a dict"
    hints, required = keys
    name = label(annotation)
    if unknown := sorted(set(value.entries) - set(hints)):
        return f"`{name}` has no field {', '.join(f'`{k}`' for k in unknown)}"
    if missing := sorted(required - set(value.entries)):
        return f"`{name}` needs {', '.join(f'`{k}`' for k in missing)}"
    return _first_misfit(builder, [(v, hints[k]) for k, v in value.entries.items()], where)


def _first_misfit(
    builder: DagBuilder | None, pairs: Sequence[tuple[Value, object]], where: str
) -> str | None:
    """The first element that doesn't fit its type."""
    for child, element in pairs:
        problem = _misfit(builder, child, element, where)
        if problem is not None:
            return problem
    return None


def _record_keys(annotation: object) -> tuple[dict[str, object], set[str]] | None:
    """A model's, dataclass's or ``TypedDict``'s fields and the required ones, else ``None``."""
    if not isinstance(annotation, type):
        return None
    if is_model(annotation):
        fields = getattr(annotation, "model_fields", {})
        hints = {name: f.annotation for name, f in fields.items()}
        return hints, {name for name, f in fields.items() if f.is_required()}
    if dataclasses.is_dataclass(annotation):
        hints = type_hints(annotation, f"`{annotation.__name__}`")
        required = {
            f.name
            for f in dataclasses.fields(annotation)
            if f.init
            and f.default is dataclasses.MISSING
            and f.default_factory is dataclasses.MISSING
        }
        init = {f.name for f in dataclasses.fields(annotation) if f.init}
        return {k: v for k, v in hints.items() if k in init}, required
    if is_typeddict(annotation):
        hints = type_hints(annotation, f"`{annotation.__name__}`")
        return hints, set(getattr(annotation, "__required_keys__", ()))
    return None


def _element_annotation(annotation: object, step: str | int) -> object:  # noqa: PLR0911
    """The annotation of one element of a container annotation (``Any`` when unclear)."""
    annotation = unwrap(annotation)
    if is_union(annotation):
        # The one member a list or dict can be (B121), else unclear.
        members = shaped_members(annotation, list if isinstance(step, int) else dict)
        annotation = members[0] if len(members) == 1 else Any
    if annotation is Any:
        return Any
    origin, args = get_origin(annotation), get_args(annotation)
    if isinstance(step, int):
        if origin in SEQUENCE_ORIGINS:
            return args[0] if args else Any
        if origin is tuple:
            items = tuple_items(args)
            return items[step] if step < len(items) else Any
        return Any
    if origin in MAPPING_ORIGINS:
        return args[1] if len(args) == 2 else Any  # noqa: PLR2004
    if is_model(annotation):
        field = getattr(annotation, "model_fields", {}).get(step)
        return field.annotation if field is not None else Any
    if isinstance(annotation, type) and (
        dataclasses.is_dataclass(annotation) or is_typeddict(annotation)
    ):
        return type_hints(annotation, f"`{annotation.__name__}`").get(step, Any)
    return Any


_DAG_CTX_TYPES: dict[DagCtxField, TypeDesc] = {
    DagCtxField.RUN_ID: ScalarType("str"),
    DagCtxField.RUN_KIND: ScalarType("str"),
    DagCtxField.PLANNED_FOR: ScalarType("datetime"),
    DagCtxField.SINCE: ScalarType("datetime"),
    DagCtxField.DAG_ID: ScalarType("str"),
    DagCtxField.EVENT_KEY: ScalarType("str"),
    DagCtxField.EVENT_AT: ScalarType("datetime"),
    DagCtxField.EVENT_NAME: UnionType((ScalarType("str"), ScalarType("none"))),
    DagCtxField.EVENT_FEDERATION: UnionType((ScalarType("str"), ScalarType("none"))),
    DagCtxField.EVENT_SENDER: UnionType((ScalarType("str"), ScalarType("none"))),
    DagCtxField.EVENT_LOCAL: ScalarType("bool"),
    DagCtxField.EVENT_VERIFIED: ScalarType("bool"),
    DagCtxField.EVENT_OWN: ScalarType("bool"),
}


def _dag_ctx_type(builder: DagBuilder, field: DagCtxField, where: str) -> TypeDesc:
    if field is not DagCtxField.EVENT_DATA:
        return _DAG_CTX_TYPES[field]
    if builder.event_data is None:
        raise ValueError(
            f"{where}: `dag_ctx.event` is known only where an event trigger starts the runs"
        )
    return builder.event_data


def may_have_field(desc: TypeDesc, name: str) -> bool:
    """Whether data of a type may have a field or key ``name``.

    It may when its type declares one, or is a dict or ``Any`` whose keys aren't known.

    Args:
        desc: The type.
        name: The field or key.

    Returns:
        True if it may.
    """
    if isinstance(desc, ScalarType):
        return desc.name == "any"
    if isinstance(desc, DictType):
        return True
    if isinstance(desc, UnionType):
        return any(may_have_field(v, name) for v in desc.variants)
    if isinstance(desc, ModelType):
        return schemas.part(desc, name) is not None
    fields = getattr(desc, "fields", None)
    return fields is not None and any(f.name == name for f in fields)


def reference_label(reference: Reference) -> str:
    """A reference as written in the DAG file, for messages.

    Args:
        reference: The reference.

    Returns:
        E.g. ``extract.rows[0]`` or ``dag_ctx.run.planned_for``.
    """
    if isinstance(reference, SecretRef):
        return reference.label()
    if isinstance(reference, ParamRef):
        return "dag_ctx.params" + "".join(
            f"[{p}]" if isinstance(p, int) else f".{p}" for p in reference.path
        )
    if isinstance(reference, DagCtxRef):
        name = reference.field.value
        return "dag_ctx.dag_id" if name == "dag_id" else f"dag_ctx.run.{name.removeprefix('run_')}"
    if isinstance(reference, OutcomeRef):
        return f"{reference.task}.outcome"
    assert isinstance(reference, OutputRef)
    on = f".on({', '.join(reference.on)})" if reference.on else ""
    path = "".join(f"[{p}]" if isinstance(p, int) else f".{p}" for p in reference.path)
    return f"{reference.task}{on}{path}"


_RENDERABLE = frozenset({"any", "str", "int", "float", "bool", "datetime", "date", "timedelta"})


def reference_type(builder: DagBuilder | None, reference: Reference, where: str) -> TypeDesc:
    """The type of the data a reference stands for.

    Args:
        builder: The DAG being defined (for upstream output types); ``None`` outside a DAG (a
            connection's values), where only secrets are known (decision 180).
        reference: The reference.
        where: Where it is used, for messages.

    Returns:
        Its type.

    Raises:
        TypeError: If the path doesn't exist in the upstream output's type.
        ValueError: If the upstream task belongs to another DAG.
    """
    if isinstance(reference, SecretRef):
        # A key's value is text; a whole secret is its keys' values by key.
        text = ScalarType("str")
        return text if reference.key is not None else DictType(text)
    if builder is None:
        raise TypeError(
            f"{where}: `{reference_label(reference)}` isn't known outside a DAG; a connection "
            "takes secrets and plain values (a run's values go to the task's own arguments)"
        )
    if isinstance(reference, DagCtxRef):
        return _dag_ctx_type(builder, reference.field, where)
    if isinstance(reference, ParamRef):
        return params_type(builder, reference.path, where)
    if reference.task not in builder.tasks:
        raise ValueError(f"task `{reference.task}` is not part of DAG `{builder.dag_id}`")
    if isinstance(reference, OutcomeRef):
        # The outcome's name, decoded into the task's enum by the receiving parameter (an
        # Outcome enum is described as `str`).
        return ScalarType("str")
    assert isinstance(reference, OutputRef)
    produced = builder.tasks[reference.task].output_type
    by_outcome = builder.outcome_types.get(reference.task, {})
    if reference.on and by_outcome:
        narrowed = [by_outcome[name] for name in reference.on]
        produced = narrowed[0] if len(narrowed) == 1 else UnionType(tuple(narrowed))
    if reference.task in builder.mapped:
        return _mapped_type(reference, produced, where)
    if by_outcome and reference.path and not reference.on:
        raise TypeError(
            f"{where}: `{reference_label(reference)}`: the output of `{reference.task}` is one of "
            f"its outcomes ({', '.join(by_outcome)}); narrow it first, e.g. "
            f"`{reference.task}.on({next(iter(by_outcome))}).{reference.path[0]}`"
        )
    found = follow_path(produced, tuple(reference.path))
    if found is None:
        raise TypeError(
            f"{where}: `{reference_label(reference)}` doesn't exist: the output of "
            f"`{reference.task}` is `{type_name(produced)}`"
        )
    return found


def params_type(builder: DagBuilder, path: Sequence[str | int], where: str) -> TypeDesc:
    """The type of the run's parameters at ``path`` (``dag_ctx.params.region``).

    Args:
        builder: The DAG being defined.
        path: Field names and indexes into the parameters.
        where: Where it is used, for messages.

    Returns:
        Its type.

    Raises:
        TypeError: If the DAG declares no params, or they have no such part.
    """
    label = reference_label(ParamRef(tuple(path)))
    if builder.params_type is None:
        raise TypeError(
            f"{where}: `{label}`: DAG `{builder.dag_id}` declares no params; declare them with "
            "`Dag(..., params=SomeDataclass)`"
        )
    found = follow_path(builder.params_type, tuple(path))
    if found is None:
        raise TypeError(
            f"{where}: `{label}` doesn't exist: the DAG's params are "
            f"`{type_name(builder.params_type)}`"
        )
    return found


def _mapped_type(reference: OutputRef, element: TypeDesc, where: str) -> TypeDesc:
    """The type a reference to a mapped task's output stands for.

    The list of its instances' outputs (each ``element``), or a part of one by index
    (``results[0].rows``); a field of every element (``results.rows``) is refused.
    """
    path = tuple(reference.path)
    if path and isinstance(path[0], str):
        raise TypeError(
            f"{where}: `{reference_label(reference)}`: `{reference.task}` is mapped, so its "
            "output is a list (one element per instance); index it (`"
            f"{reference.task}[0].{path[0]}`), or gather the field in a task"
        )
    found = follow_path(ListType(element), path)
    if found is None:
        raise TypeError(
            f"{where}: `{reference_label(reference)}` doesn't exist: the output of "
            f"`{reference.task}` is `list[{type_name(element)}]`"
        )
    return found


def is_renderable(desc: TypeDesc) -> bool:
    """Whether values of a type can be rendered into a command line or a template.

    Args:
        desc: The type.

    Returns:
        True for strings, numbers, booleans, dates, times, durations and ``Any`` (and unions
        of them), and a model's field holding text, a number or a boolean (a model's date is
        its text: a format spec such as ``%Y`` doesn't apply to it); ``None``, lists, dicts
        and classes can't be rendered.
    """
    if isinstance(desc, UnionType):
        return all(is_renderable(v) for v in desc.variants)
    if isinstance(desc, ModelType):
        # A model's field as Pydantic writes it: text, a number or a boolean.
        return schemas.is_scalar(desc)
    if isinstance(desc, LiteralType):
        # Its value as stored, a JSON scalar the agent renders as any other (B153).
        return all(isinstance(v, str | int | float) for v in desc.values)
    return isinstance(desc, ScalarType) and desc.name in _RENDERABLE


def _is_date_like(desc: TypeDesc) -> bool:
    if isinstance(desc, UnionType):
        return all(_is_date_like(v) for v in desc.variants)
    return isinstance(desc, ScalarType) and desc.name in ("datetime", "date", "any")


def check_template_references(builder: DagBuilder | None, template: Template, where: str) -> None:
    """Checks that every reference in a template exists and can be rendered.

    Args:
        builder: The DAG being defined (``None`` outside one, see :func:`reference_type`).
        template: The template.
        where: Where it is used, for messages.

    Raises:
        TypeError: For a missing path, a type that can't be rendered (e.g. ``None`` or a
            list), or a strftime spec on something that isn't a date or a time.
    """
    for part in template.parts:
        if not isinstance(part, TemplateRef):
            continue
        desc = reference_type(builder, part.reference, where)
        if not is_renderable(desc):
            raise TypeError(
                f"{where}: a value of type `{type_name(desc)}` can't be rendered into text; "
                "pass a part of it (e.g. a field), or convert it in a task"
            )
        if part.format and "%" in part.format and not _is_date_like(desc):
            raise TypeError(
                f"{where}: `:{part.format}` formats dates and times, but "
                f"`{reference_label(part.reference)}` is `{type_name(desc)}`"
            )
