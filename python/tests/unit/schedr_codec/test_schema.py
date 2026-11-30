"""The stored form's JSON Schema (decision 539): what encode writes, every case validated."""

from __future__ import annotations

from dataclasses import dataclass, field, make_dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Generic, Literal, NotRequired, TypedDict, TypeVar

import pytest
from jsonschema import Draft202012Validator
from pydantic import BaseModel

from schedr_codec.annotations import TypeModelError
from schedr_codec.codec import encode
from schedr_codec.schema import arguments_schema, json_schema


@dataclass(frozen=True)
class Job:
    name: str
    days: int = 1
    tags: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class Tree:
    label: str
    children: list[Tree]


class Options(TypedDict, total=False):
    retries: int


def valid(annotation: object, value: object) -> bool:
    schema = json_schema(annotation)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema).is_valid(encode(value, annotation))


@pytest.mark.parametrize(
    ("annotation", "value"),
    [
        (int, 3),
        (float, 1.5),
        (str, "a"),
        (bool, True),
        (None, None),
        (int | None, None),
        (Literal["a", "b"], "b"),
        (list[int], [1, 2]),
        (dict[str, int], {"a": 1}),
        (dict[str, int], {"$date": 1}),  # escaped as `$dict`
        (tuple[int, str], (1, "a")),
        (datetime, datetime(2026, 11, 30, 3, tzinfo=UTC)),
        (date, date(2026, 11, 30)),
        (timedelta, timedelta(seconds=5)),
        (Job, Job("load", 3, ["x"])),
        (Tree, Tree("a", [Tree("b", [])])),
        (Options, {"retries": 2}),
        (Any, {"x": [1, (2, 3)]}),
    ],
)
def test_what_encode_writes_fits_its_schema(annotation: object, value: object) -> None:
    assert valid(annotation, value)


def test_a_wrong_form_does_not_fit() -> None:
    schema = Draft202012Validator(json_schema(Job))
    assert not schema.is_valid({"name": "load"})  # every field is stored
    assert not schema.is_valid({"name": "load", "days": 1, "tags": [], "extra": 1})
    assert not Draft202012Validator(json_schema(date)).is_valid("2026-11-30")


def test_a_recursive_class_is_one_definition() -> None:
    schema = json_schema(Tree)
    assert schema["$ref"] == "#/$defs/Tree"
    assert set(schema["$defs"]) == {"Tree"}


def test_a_calls_arguments_leave_out_what_has_a_default() -> None:
    schema = arguments_schema({"job": (Job, False), "priority": (int, True)}, Job)
    assert schema["arguments"]["required"] == ["job"]
    assert schema["returns"] == {"$ref": "#/$defs/Job"}
    call = {"job": encode(Job("a"), Job)}
    assert Draft202012Validator({**schema["arguments"], "$defs": schema["$defs"]}).is_valid(call)


def test_a_type_the_codec_doesnt_store_is_refused() -> None:
    with pytest.raises(TypeModelError, match="not supported"):
        json_schema(set[int])


T = TypeVar("T", default=int)


@dataclass(frozen=True)
class Box(Generic[T]):
    value: T | None = None


TaggedKey = TypedDict("TaggedKey", {"$date": int, "other": NotRequired[int]})


def _item_class(module: str) -> type:
    """A dataclass named `Item`, as another module would define one."""
    made = make_dataclass("Item", [("n", int)], frozen=True)
    made.__module__ = module
    return made


def test_the_schema_follows_encode_in_the_cases_agys_review_found() -> None:
    # `tuple[()]`: a valid schema (an empty `prefixItems` isn't).
    assert valid(tuple[()], ())
    # A TypedDict holding only its tag key: escaped, and the schema says so.
    assert valid(TaggedKey, {"$date": 1})
    # A generic dataclass without its parameter: the default filled, as `encode` does.
    assert valid(Box, Box(3))
    # Two classes of one name: each its own definition.
    first, second = _item_class("a"), _item_class("b")
    paired = tuple[first, second]  # type: ignore[valid-type]
    assert valid(paired, (first(1), second(2)))
    assert len(json_schema(paired)["$defs"]) == 2


class Holder(BaseModel):
    data: dict[str, int]


def test_a_models_dicts_may_be_escaped_as_encode_escapes_them() -> None:
    assert valid(Holder, Holder(data={"$date": 1}))


@dataclass(frozen=True)
class Item:
    dc_field: str


@dataclass(frozen=True)
class Node:
    name: str


def _models() -> tuple[type[BaseModel], type[BaseModel], type[BaseModel]]:
    """Models named as the dataclasses above, as another module would define them: an `Item`, a
    model holding it, and a recursive `Node`."""

    class Item(BaseModel):
        pyd_field: int

    class ItemHolder(BaseModel):
        item: Item

    class Node(BaseModel):
        val: int
        child: Node | None = None

    Node.model_rebuild(_types_namespace={"Node": Node})
    return Item, ItemHolder, Node


class WithTagged(BaseModel):
    tag: TaggedKey


def _things() -> tuple[type, type, type]:
    """Three classes named `Thing` in one module."""
    made = [make_dataclass("Thing", [(field_name, int)], frozen=True) for field_name in "abc"]
    return made[0], made[1], made[2]


def test_every_definition_has_a_key_of_its_own_and_every_reference_resolves() -> None:
    """agy's review, round 2: a model's own definitions, three classes of one name, a `/`."""
    item, holder, node = _models()
    pair = tuple[Item, holder]  # type: ignore[valid-type]
    assert valid(pair, (Item("hi"), holder(item=item(pyd_field=7))))
    nodes = tuple[Node, node]  # type: ignore[valid-type]
    assert valid(nodes, (Node("n"), node(val=1, child=node(val=2))))
    a, b, c = _things()
    things = tuple[a, b, c]  # type: ignore[valid-type]
    assert valid(things, (a(1), b(2), c(3)))
    assert len(json_schema(things)["$defs"]) == 3
    for text in ["a/b", "a~1b", "50%"]:
        assert valid(Box[Literal[text]], Box(text)), text  # type: ignore[valid-type]


def test_a_typeddict_in_a_model_may_be_escaped_as_encode_escapes_it() -> None:
    assert valid(WithTagged, WithTagged(tag={"$date": 1}))  # pyright: ignore[reportArgumentType]
