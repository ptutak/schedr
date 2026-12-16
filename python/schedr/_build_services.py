"""The extension services a task's function calls, found in its code."""

import contextlib
import logging
import sys
import sysconfig
import types
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import cast

from schedr._model import ServiceUse
from schedr_extension._typed import ServiceProxy, extension_of, proxy_of, versions_of

# The logger it had in _build, so log records keep their name.
_log = logging.getLogger("schedr._build")


def services_of(function: Callable[..., object]) -> list[ServiceProxy]:
    """The service proxies ``function`` refers to (decision 536).

    By name in its globals or its closure, through a module it names
    (``my_extension.service``, ``my_extension.api.service``), in its nested functions, the
    functions it calls (a module's too: ``helpers.submit()``), what it wraps, and a proxy's
    method bound to a name (``add = counter.add``).

    Args:
        function: A task's, sensor's or trigger's function.

    Returns:
        The proxies, each once.
    """
    found: dict[int, ServiceProxy] = {}
    seen: set[tuple[int, frozenset[str]]] = set()
    # A function, or a module with the names its referrer reads from it.
    pending: list[tuple[object, frozenset[str]]] = [(function, frozenset())]

    def take(value: object, names: frozenset[str]) -> None:
        proxy = value if isinstance(value, ServiceProxy) else proxy_of(value)
        if proxy is not None:
            found[id(proxy)] = proxy
        elif isinstance(value, types.ModuleType):
            # An installed interface's module too: only the names read from it are looked at.
            pending.append((value, names))
        elif callable(value) and not _library_code(value):
            pending.append((value, frozenset()))

    while pending:
        current, names = pending.pop()
        if (id(current), names) in seen:
            continue
        seen.add((id(current), names))
        if isinstance(current, types.ModuleType):
            # `my_ext.api.counter`, `helpers.submit()`: what it holds by those names (agy's
            # review: a submodule and a function of the DAG's were missed).
            for name in names:
                take(getattr(current, name, None), names)
            continue
        wrapped = getattr(current, "__wrapped__", None)
        if wrapped is not None:
            pending.append((wrapped, frozenset()))
        values, referred = _referred(current)
        for value in values:
            take(value, frozenset(referred))
    return list(found.values())


_LIBRARY_PATHS = tuple(
    {
        Path(path).resolve()
        for key in ("stdlib", "platstdlib", "purelib", "platlib")
        if (path := sysconfig.get_paths().get(key))
    }
)


def _library_code(function: object) -> bool:
    """Whether ``function`` is the standard library's, an installed package's or schedr's.

    Such code isn't followed for services: its references can't be a DAG's proxies, and a large
    library would be walked on every parse. A DAG root's own code is followed, wherever it is.
    """
    module = sys.modules.get(getattr(function, "__module__", None) or "")
    name = getattr(module, "__name__", "")
    if name.split(".")[0] in {"schedr", "schedr_extension", "schedr_codec", "builtins"}:
        return True
    file = getattr(module, "__file__", None)
    if not isinstance(file, str):
        return module is not None and name != "__main__"
    # By path, not by text: `<stdlib>_dags/` isn't in the standard library (agy's review).
    resolved = Path(file).resolve()
    return any(resolved.is_relative_to(path) for path in _LIBRARY_PATHS)


def log_found(who: str, found: Sequence[ServiceProxy]) -> None:
    """Says which services ``who``'s code was found to call (what is found is logged)."""
    if found:
        names = ", ".join(sorted({extension_of(proxy) for proxy in found}))
        _log.info("%s calls the service of %s", who, names)


def _referred(function: object) -> tuple[list[object], set[str]]:
    """What ``function`` refers to: its closure's values and the globals it names, and the names.

    Nothing for what isn't a Python function.
    """
    code = getattr(function, "__code__", None)
    if not isinstance(code, types.CodeType):
        return [], set()
    globals_ = cast("dict[str, object]", getattr(function, "__globals__", {}))
    closure = cast("tuple[types.CellType, ...]", getattr(function, "__closure__", None) or ())
    values: list[object] = []
    for cell in closure:
        with contextlib.suppress(ValueError):  # an empty cell
            values.append(cell.cell_contents)
    names = set(_code_names(code))
    values.extend(globals_[name] for name in names if name in globals_)
    return values, names


def _code_names(code: types.CodeType) -> list[str]:
    """The global and attribute names ``code`` and the code nested in it use."""
    names = list(code.co_names)
    for constant in code.co_consts:
        if isinstance(constant, types.CodeType):
            names.extend(_code_names(constant))
    return names


def service_uses(proxies: Sequence[ServiceProxy], where: str) -> tuple[ServiceUse, ...]:
    """Each service in ``proxies`` once, at the versions every proxy of it allows.

    Raises:
        TypeError: For a service with no version in common.
    """
    by_name: dict[str, list[str]] = {}
    for proxy in proxies:
        versions = list(versions_of(proxy))
        if extension_of(proxy) in by_name:
            common = [v for v in by_name[extension_of(proxy)] if v in versions]
            if not common:
                raise TypeError(
                    f"{where} calls the {extension_of(proxy)} service at "
                    f"{', '.join(by_name[extension_of(proxy)])} and at {', '.join(versions)}: no "
                    "version in common"
                )
            by_name[extension_of(proxy)] = common
        else:
            by_name[extension_of(proxy)] = versions
    return tuple(ServiceUse(name, tuple(versions)) for name, versions in sorted(by_name.items()))
