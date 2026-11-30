"""The JSON Schemas of a service's or a typed plugin's calls (decision 539).

A service or a plugin written in another language takes its arguments, and gives its result,
in schedr's stored JSON form (``schedr_codec.schema``); these schemas, one per method, are what
its author generates types from::

    python -m schedr_extension.schemas my_extension.api:spark

prints them for the service (``connect_service``) or the plugin (``connect_plugin``) that module
names, as one JSON object by method, each with its fingerprint.
"""

import importlib
import inspect
import json
import sys
from collections.abc import Mapping, Sequence

from schedr_codec.schema import Schema, arguments_schema
from schedr_extension._typed import ServiceProxy, methods_of
from schedr_extension._typed_plugin import Plugin


def method_schemas(target: object) -> dict[str, Schema]:
    """Each method's schemas: its arguments by name, and its result.

    Args:
        target: A service's proxy, typed as its ``Protocol`` (what ``connect_service``
            gives), or a typed plugin (``connect_plugin``'s; its one method is ``run``).

    Returns:
        By method name: ``{"arguments": ..., "returns": ..., "$defs": ..., "fingerprint": ...}``.

    Raises:
        TypeError: For anything else.
    """
    if isinstance(target, Plugin):
        parameters = list(target.run_signature.parameters.values())[1:]
        return {"run": {**_schemas(parameters, target.hints), "fingerprint": target.fingerprint}}
    if isinstance(target, ServiceProxy):
        # Each with its fingerprint: a service in another language lists them in its hello, its
        # callers then checked as a Python service's are (decision note 48).
        return {
            name: {
                **_schemas(list(method.signature.parameters.values()), method.hints),
                "fingerprint": method.fingerprint,
            }
            for name, method in methods_of(target).items()
        }
    msg = f"{target!r} is neither a service (connect_service) nor a plugin (connect_plugin)"
    raise TypeError(msg)


def _schemas(parameters: Sequence[inspect.Parameter], hints: Mapping[str, object]) -> Schema:
    given = {p.name: (hints[p.name], p.default is not inspect.Parameter.empty) for p in parameters}
    return arguments_schema(given, hints["return"])


def main(argv: Sequence[str] | None = None) -> int:
    """Prints the schemas of the service or plugin ``module:name`` names.

    Args:
        argv: ``[module:name]`` (``sys.argv[1:]`` by default).

    Returns:
        0, or 2 for a wrong start.
    """
    args = sys.argv[1:] if argv is None else list(argv)
    if len(args) != 1 or ":" not in args[0]:
        print("usage: python -m schedr_extension.schemas <module>:<name>", file=sys.stderr)
        return 2
    module, name = args[0].split(":", 1)
    try:
        imported = importlib.import_module(module)
    except ImportError as e:
        print(f"can't import `{module}`: {e}", file=sys.stderr)
        return 2
    target = getattr(imported, name, None)
    if not isinstance(target, ServiceProxy | Plugin):
        print(f"`{args[0]}` is neither a service nor a typed plugin", file=sys.stderr)
        return 2
    print(json.dumps(method_schemas(target), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
