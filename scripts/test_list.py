#!/usr/bin/env python3
r"""The refactors' safety net (plan/1.5.2.toml): the tests before a step are the tests after it.

A refactor changes no behaviour, so every test there was before it is there after it, still
running, and each part of the code is covered no less. A test may only move or be renamed, and
the step names how; new tests are welcome. This script records both and compares them, and it
fails loudly on anything it can't account for: a guard that passes on missing data is no guard.

- `snapshot OUT`: every Rust test (`cargo nextest list`, the stress suite and ignored tests
  included, without the user's nextest config) with whether it is ignored, and every Python test
  (pytest's collection of `python/tests` and `examples`, as `make` runs them, without
  `PYTEST_ADDOPTS`) with whether pytest would skip it or expect it to fail, conditions evaluated
  as pytest evaluates them. A suite not listed or with no test (each crate's library and test
  targets, each Python test folder), a test dropped from the collection or a module skipped
  whole fails it.
- `coverage OUT`: line coverage per crate and per Python package, from the data the last
  `make test` left (`cargo llvm-cov report`, `coverage json`); a crate or package with no data
  fails it (a partial run).
- `compare BEFORE AFTER [--rename OLD NEW]...`: fails when a test of BEFORE is missing from AFTER
  or newly held back, or when a part's coverage fell by more than `--tolerance` points or went;
  each snapshot is checked complete again (every crate and test folder, every part). `--rename OLD
  NEW` gives names starting with OLD the prefix NEW (a module moved); a rename that renames
  nothing, or two tests renamed onto one name, fails too.

Usage:
    python3 scripts/test_list.py snapshot target/safety/before-tests.json
    python3 scripts/test_list.py coverage target/safety/before-coverage.json
    python3 scripts/test_list.py compare before.json after.json \
        --rename 'rust schedr-master core::tests::' 'rust schedr-master core::tests::arrivals::'
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# As `make test-rust` counts it: unit-test files and `main.rs` aren't measured (cargo-llvm-cov
# leaves `tests/` folders out on its own).
LLVM_COV_IGNORE = r"(^|/)(tests|main)\.rs$"
# Coverage may move a little run to run (code reached only under some timings).
TOLERANCE = 0.1
# What `make test-python` and `make test-integration` run.
PYTHON_TEST_PATHS = ("python/tests", "examples")
# The Python packages coverage measures (`[tool.coverage.run] source`).
PYTHON_PACKAGES = ("schedr", "schedr_codec", "schedr_extension")
# What holds a test back: Rust's `#[ignore]`, pytest's skip and expected failure.
HELD = ("ignored", "skip", "xfail")
# Settings that would narrow what the tools list.
NARROWING_ENV = ("PYTEST_ADDOPTS", "NEXTEST_PROFILE")
PAIR = 2
# Far below a line's share of any part (one line in a million is 0.0001 points).
FLOAT_SLACK = 1e-9

type Json = bool | int | float | str | list[Json] | dict[str, Json] | None
# A test's name, with what holds it back (`HELD`).
type Tests = dict[str, list[str]]
# A part of the code (`rust <crate>`, `python <package>`) and its lines: covered, all.
type Coverage = dict[str, tuple[int, int]]


class SafetyError(Exception):
    """A snapshot couldn't be taken, read or trusted."""


def count(value: Json) -> int | None:
    """A JSON integer 0 or more, or None (`bool` is an `int` in Python, never a count here)."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value >= 0 else None


def counts(lines: Sequence[Json]) -> tuple[int, int] | tuple[None, None]:
    """Covered and all lines, the covered no more than all; (None, None) otherwise."""
    if len(lines) != PAIR:
        return None, None
    covered, total = count(lines[0]), count(lines[1])
    if covered is None or total is None or covered > total:
        return None, None
    return covered, total


def rust_tests(listing: Mapping[str, Json]) -> Tests:
    """The tests of `cargo nextest list --message-format json`, `rust <binary> <test>`.

    Every suite must have been listed (not skipped by a filter or profile), every test must have
    matched, and none may be missing its `ignored` field.
    """
    suites = listing.get("rust-suites")
    if not isinstance(suites, dict) or not suites:
        raise SafetyError("nextest listed no `rust-suites`: was its format changed?")
    tests: Tests = {}
    for binary, suite in suites.items():
        if not isinstance(suite, dict) or suite.get("status") != "listed":
            raise SafetyError(f"nextest didn't list the suite `{binary}`: a filter or a profile?")
        cases = suite.get("testcases")
        if not isinstance(cases, dict):
            raise SafetyError(f"nextest's suite `{binary}` has no `testcases`")
        for name, case in cases.items():
            ignored = case.get("ignored") if isinstance(case, dict) else None
            if not isinstance(ignored, bool):
                raise SafetyError(f"nextest's test `{binary} {name}` has no `ignored` field")
            match = case.get("filter-match") if isinstance(case, dict) else None
            if not isinstance(match, dict) or match.get("status") != "matches":
                raise SafetyError(f"nextest filtered out `{binary} {name}`: {match!r}")
            tests[f"rust {binary} {name}"] = ["ignored"] if ignored else []
    return tests


def python_tests(collected: Iterable[tuple[str, Iterable[str]]]) -> Tests:
    """Pytest's collected items (node ID, what holds each back) as `python <node ID>`."""
    tests: Tests = {}
    for node, held in collected:
        unknown = set(held) - set(HELD)
        if unknown:
            raise SafetyError(f"`{node}` is held back by {sorted(unknown)}, unknown here")
        if f"python {node}" in tests:
            raise SafetyError(f"pytest collected `{node}` twice")
        tests[f"python {node}"] = sorted(set(held))
    return tests


def renamed(tests: Tests, renames: Sequence[tuple[str, str]]) -> Tests:
    """`tests` with each name starting with a rename's old prefix given its new one.

    The first rename that matches applies. A rename applied to no test (none matches, or each
    one an earlier rename took) and two tests given one name are errors: the step's list is
    wrong, and a merged name would hide a lost test.
    """
    for old, new in renames:
        if not old or old == new:
            raise SafetyError(f"a rename must change a prefix: {old!r} to {new!r}")
    applied = [0] * len(renames)
    out: Tests = {}
    source: dict[str, str] = {}
    for name, held in tests.items():
        new_name = name
        for i, (old, new) in enumerate(renames):
            if name.startswith(old):
                new_name = new + name[len(old) :]
                applied[i] += 1
                break
        if new_name in out:
            raise SafetyError(f"`{source[new_name]}` and `{name}` both become `{new_name}`")
        out[new_name] = held
        source[new_name] = name
    unused = [old for (old, _), n in zip(renames, applied, strict=True) if n == 0]
    if unused:
        raise SafetyError(f"renames applied to no test: {', '.join(repr(u) for u in unused)}")
    return out


def compare_tests(before: Tests, after: Tests) -> tuple[list[str], list[str]]:
    """What went wrong (tests lost, newly held back, or added held back) and what was added.

    A test added already ignored, skipped or expected to fail is held back without anyone
    asking (`AI_INSTRUCTIONS.md`, Tests), so it fails as one newly held back does.
    """
    problems = [f"lost: {name}" for name in sorted(before.keys() - after.keys())]
    added = sorted(after.keys() - before.keys())
    for name in sorted(before.keys() & after.keys()) + added:
        held = sorted(set(after[name]) - set(before.get(name, [])))
        if held:
            problems.append(f"{'added' if name in added else 'now'} {'/'.join(held)}: {name}")
    return problems, added


def percent(lines: tuple[int, int]) -> float:
    """Covered lines in percent; a part with no lines counts as covered."""
    covered, total = lines
    return 100.0 if total == 0 else 100.0 * covered / total


def compare_coverage(before: Coverage, after: Coverage, tolerance: float) -> list[str]:
    """The parts whose coverage fell by more than `tolerance` points, or that went.

    A part whose measured lines all went fails too: it would read as 100% covered.
    """
    problems = []
    for part in sorted(before):
        if part not in after:
            problems.append(f"coverage gone: {part}")
            continue
        if before[part][1] > 0 and after[part][1] == 0:
            problems.append(f"no lines measured any more: {part}")
            continue
        was, now = percent(before[part]), percent(after[part])
        # Within a hair of the tolerance is within it: 80.2 - 0.1 is 80.10000000000001 in floats.
        if was - now > tolerance + FLOAT_SLACK:
            problems.append(f"coverage fell: {part} {was:.2f}% -> {now:.2f}%")
    return problems


def part_of(path: str, root: Path = ROOT) -> str | None:
    """The part a measured file belongs to: `rust <crate>` or `python <package>`.

    Read from its place inside `root` (`crates/<crate>/...`, `python/<package>/...`); None for a
    file outside it.
    """
    file = Path(path) if Path(path).is_absolute() else root / path
    try:
        inside = file.resolve().relative_to(root.resolve()).parts
    except ValueError:
        return None
    kinds = {"crates": "rust", "python": "python"}
    if len(inside) <= PAIR or inside[0] not in kinds:
        return None
    return f"{kinds[inside[0]]} {inside[1]}"


def add_lines(out: Coverage, part: str | None, lines: tuple[Json, Json], name: str) -> None:
    """One file's lines (covered, all) added to its part's; numbers that aren't counts fail."""
    if part is None:
        return
    covered, total = counts(lines)
    if covered is None or total is None:
        raise SafetyError(f"the coverage of `{name}` isn't two counts: {lines!r}")
    was = out.get(part, (0, 0))
    out[part] = (was[0] + covered, was[1] + total)


def rust_coverage(report: Mapping[str, Json], root: Path = ROOT) -> Coverage:
    """Lines per crate from `cargo llvm-cov report --json --summary-only`."""
    data = report.get("data")
    if not isinstance(data, list) or not data:
        raise SafetyError("llvm-cov's report has no `data`: run `make test-rust` first")
    files: list[Json] = []
    for export in data:
        listed = export.get("files") if isinstance(export, dict) else None
        if not isinstance(listed, list):
            raise SafetyError("llvm-cov's report has an export without `files`")
        files.extend(listed)
    out: Coverage = {}
    for entry in files:
        name = entry.get("filename") if isinstance(entry, dict) else None
        if not isinstance(entry, dict) or not isinstance(name, str):
            raise SafetyError(f"llvm-cov's report has a file without a name: {entry!r:.200}")
        summary = entry.get("summary")
        lines = summary.get("lines") if isinstance(summary, dict) else None
        if not isinstance(lines, dict):
            raise SafetyError(f"llvm-cov's report has no lines for `{name}`")
        add_lines(out, part_of(name, root), (lines.get("covered"), lines.get("count")), name)
    return out


def python_coverage(report: Mapping[str, Json], root: Path = ROOT) -> Coverage:
    """Lines per package from `coverage json`."""
    files = report.get("files")
    if not isinstance(files, dict):
        raise SafetyError("coverage's report has no `files`: run `make test-python` first")
    out: Coverage = {}
    for name, entry in files.items():
        summary = entry.get("summary") if isinstance(entry, dict) else None
        if not isinstance(summary, dict):
            raise SafetyError(f"coverage's report has no summary for `{name}`")
        lines = (summary.get("covered_lines"), summary.get("num_statements"))
        add_lines(out, part_of(name, root), lines, name)
    return out


def expected_parts(root: Path = ROOT) -> set[str]:
    """Every part a full `make test` measures: each crate, each measured Python package."""
    return {f"rust {c}" for c in expected_crates(root)} | {f"python {p}" for p in PYTHON_PACKAGES}


def expected_crates(root: Path = ROOT) -> set[str]:
    """Every crate of the workspace, by its folder (each crate's name is its folder's)."""
    return {d.name for d in (root / "crates").iterdir() if (d / "Cargo.toml").is_file()}


def rust_suites(metadata: Mapping[str, Json]) -> set[str]:
    """The test suites every full listing has, from `cargo metadata --no-deps`.

    Each crate's library (`rust <crate> `) and each of its test targets
    (`rust <crate>::<target> `), as nextest names their tests. Binaries may hold no test, so
    they aren't required.
    """
    packages = metadata.get("packages")
    if not isinstance(packages, list) or not packages:
        raise SafetyError("cargo's metadata has no `packages`")
    suites = set()
    for package in packages:
        name = package.get("name") if isinstance(package, dict) else None
        targets = package.get("targets") if isinstance(package, dict) else None
        if not isinstance(name, str) or not isinstance(targets, list):
            raise SafetyError(f"cargo's metadata has a malformed package: {package!r:.200}")
        for target in targets:
            kinds = target.get("kind") if isinstance(target, dict) else None
            target_name = target.get("name") if isinstance(target, dict) else None
            if not isinstance(kinds, list) or not isinstance(target_name, str):
                raise SafetyError(f"cargo's metadata has a malformed target in `{name}`")
            if "lib" in kinds:
                suites.add(f"rust {name} ")
            if "test" in kinds:
                suites.add(f"rust {name}::{target_name} ")
    return suites


def python_suites(root: Path = ROOT) -> set[str]:
    """The Python test suites.

    Each folder of `python/tests` holding a test file, and each other test path (`examples`).
    """
    tests = root / "python" / "tests"
    folders = {
        f"python python/tests/{d.name}/"
        for d in tests.iterdir()
        if d.is_dir() and any(d.rglob("test_*.py"))
    }
    return folders | {f"python {path}/" for path in PYTHON_TEST_PATHS if path != "python/tests"}


def expected_suites() -> set[str]:
    """Every test suite a full snapshot has, each a prefix of its tests' names."""
    metadata = run(["cargo", "metadata", "--no-deps", "--format-version", "1"])
    return rust_suites(load_json(metadata, "cargo's metadata")) | python_suites()


def complete_tests(tests: Tests, suites: set[str]) -> Tests:
    """`tests` if every suite has a test in it; a partial snapshot fails, naming what's missing."""
    missing = [s.strip() for s in sorted(suites) if not any(n.startswith(s) for n in tests)]
    if missing:
        raise SafetyError(f"no tests in {', '.join(missing)}: a partial snapshot?")
    return tests


def complete(coverage: Coverage, expected: set[str]) -> Coverage:
    """`coverage` if every expected part has measured lines.

    A partial run fails, naming what's missing: every crate and package has code, so none
    measured is none run.
    """
    missing = sorted(p for p in expected if coverage.get(p, (0, 0))[1] == 0)
    if missing:
        raise SafetyError(f"no coverage for {', '.join(missing)}: run the whole `make test` first")
    return coverage


def clean_env() -> dict[str, str]:
    """This process's environment without what would narrow a tool's list."""
    return {k: v for k, v in os.environ.items() if k not in NARROWING_ENV}


def run(command: Sequence[str]) -> str:
    """A command's output, run at the repository's root; its failure named, with its output."""
    try:
        done = subprocess.run(
            command, cwd=ROOT, capture_output=True, text=True, check=False, env=clean_env()
        )
    except OSError as error:
        raise SafetyError(f"`{command[0]}` couldn't run: {error}") from error
    if done.returncode != 0:
        output = (done.stdout[-3000:] + "\n" + done.stderr[-3000:]).strip()
        raise SafetyError(f"`{' '.join(command)}` failed ({done.returncode}):\n{output}")
    return done.stdout


def load_json(text: str, what: str) -> dict[str, Json]:
    """`text` read as a JSON object."""
    try:
        value: Json = json.loads(text)
    except json.JSONDecodeError as error:
        raise SafetyError(f"{what} isn't JSON: {error}") from error
    if not isinstance(value, dict):
        raise SafetyError(f"{what} isn't a JSON object")
    return value


def collected_items(value: Mapping[str, Json]) -> list[tuple[str, list[str]]]:
    """The collection's items, each a node ID and what holds it back; anything else fails."""
    items = value.get("items")
    if not isinstance(items, list):
        raise SafetyError("the Python collection has no `items`")
    collected = []
    for item in items:
        if not (isinstance(item, list) and len(item) == PAIR and isinstance(item[0], str)):
            raise SafetyError(f"the Python collection has a malformed item: {item!r:.200}")
        held = item[1]
        if not isinstance(held, list) or not all(isinstance(h, str) for h in held):
            raise SafetyError(f"the Python collection's `{item[0]}` has malformed marks")
        collected.append((item[0], [str(h) for h in held]))
    return collected


def collect_python() -> list[tuple[str, list[str]]]:
    """Pytest's collection, run inside the project's environment (where pytest is)."""
    # Into a file: pytest prints its own collection on stdout.
    target = ROOT / "target" / "safety"
    try:
        target.mkdir(parents=True, exist_ok=True)
        handle, name = tempfile.mkstemp(prefix="python-tests-", suffix=".json", dir=target)
        os.close(handle)
    except OSError as error:
        raise SafetyError(f"no file for the Python collection in {target}: {error}") from error
    out = Path(name)
    try:
        script = str(Path(__file__).resolve())
        run(["uv", "run", "--no-sync", "python", script, "_collect-python", name])
        return collected_items(load_json(out.read_text(), "the Python collection"))
    except (OSError, UnicodeDecodeError) as error:
        raise SafetyError(f"the Python collection can't be read from {out}: {error}") from error
    finally:
        out.unlink(missing_ok=True)


def _collect_python_here(out: Path) -> int:
    """Inside the environment: collect the Python tests, each with what holds it back.

    Written to `out`; a test deselected or a module skipped whole fails it.
    """
    import pytest  # noqa: PLC0415  (only in the project's environment)
    from _pytest.skipping import (  # noqa: PLC0415  (pytest's own evaluation of skips)
        evaluate_skip_marks,
        evaluate_xfail_marks,
    )

    def held(item: pytest.Item) -> list[Json]:
        marks: list[Json] = []
        function = getattr(item, "obj", None)
        owner = getattr(item, "cls", None)
        unittest_skip = any(getattr(o, "__unittest_skip__", False) for o in (function, owner))
        if evaluate_skip_marks(item) is not None or unittest_skip:
            marks.append("skip")
        unittest_xfail = any(
            getattr(o, "__unittest_expecting_failure__", False) for o in (function, owner)
        )
        if evaluate_xfail_marks(item) is not None or unittest_xfail:
            marks.append("xfail")
        return marks

    class Collector:
        def __init__(self) -> None:
            self.items: list[list[Json]] = []
            self.lost: list[str] = []
            self.reported: set[str] = set()
            self.deselected: set[str] = set()

        def pytest_deselected(self, items: Sequence[pytest.Item]) -> None:
            self.lost.extend(f"deselected: {item.nodeid}" for item in items)
            self.deselected.update(item.nodeid for item in items)

        def pytest_collectreport(self, report: pytest.CollectReport) -> None:
            if report.skipped:
                self.lost.append(f"skipped whole: {report.nodeid}")
            self.reported.update(r.nodeid for r in report.result if isinstance(r, pytest.Item))

        def pytest_collection_finish(self, session: pytest.Session) -> None:
            self.items = [[item.nodeid, held(item)] for item in session.items]
            # A plugin may drop tests without telling (no `pytest_deselected`).
            kept = {item.nodeid for item in session.items}
            for node in sorted(self.reported - kept - self.deselected):
                self.lost.append(f"dropped from the collection: {node}")

    collector = Collector()
    args = [*PYTHON_TEST_PATHS, "--collect-only", "-q", "-p", "no:cacheprovider"]
    code = pytest.main(args, plugins=[collector])
    if code != 0:
        print(
            f"pytest's collection failed ({code}); `python/tests/ui` needs the `ui-test` group "
            "(`uv sync --group ui-test`)",
            file=sys.stderr,
        )
        return 1
    if collector.lost or not collector.items:
        for line in collector.lost or ["no tests collected"]:
            print(line, file=sys.stderr)
        return 1
    out.write_text(json.dumps({"items": collector.items}))
    return 0


def snapshot() -> Tests:
    """Every Rust and Python test now; every crate and test folder must have some."""
    listing = run(
        [
            "cargo",
            "nextest",
            "list",
            "--workspace",
            "--ignore-default-filter",
            "--run-ignored",
            "all",
            "--user-config-file",
            "none",
            "--message-format",
            "json",
        ]
    )
    rust = rust_tests(load_json(listing, "nextest's list"))
    return complete_tests(rust | python_tests(collect_python()), expected_suites())


def coverage() -> Coverage:
    """Coverage per part, from the data the last `make test` left; every part present."""
    rust = run(
        [
            "cargo",
            "llvm-cov",
            "report",
            "--json",
            "--summary-only",
            "--ignore-filename-regex",
            LLVM_COV_IGNORE,
        ]
    )
    # The floor is `make test`'s to enforce, not this report's.
    python = run(["uv", "run", "--no-sync", "coverage", "json", "-q", "--fail-under=0", "-o", "-"])
    measured = rust_coverage(load_json(rust, "llvm-cov's report")) | python_coverage(
        load_json(python, "coverage's report")
    )
    return complete(measured, expected_parts())


def write(path: Path, kind: str, data: Mapping[str, object]) -> None:
    """A snapshot file: its kind and its data."""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"kind": kind, "data": data}, indent=1, sort_keys=True) + "\n")
    except OSError as error:
        raise SafetyError(f"{path} can't be written: {error}") from error


def read(path: Path) -> tuple[str, dict[str, Json]]:
    """A snapshot file's kind and data; an empty one fails."""
    try:
        text = path.read_text()
    except (OSError, UnicodeDecodeError) as error:
        raise SafetyError(f"{path} can't be read: {error}") from error
    value = load_json(text, str(path))
    kind, data = value.get("kind"), value.get("data")
    if kind not in ("tests", "coverage") or not isinstance(data, dict):
        raise SafetyError(f"{path} isn't a snapshot of this script")
    if not data:
        raise SafetyError(f"{path} is an empty snapshot")
    return str(kind), data


def as_tests(data: Mapping[str, Json], path: Path) -> Tests:
    """A tests snapshot's data; anything else in it fails."""
    tests: Tests = {}
    for name, held in data.items():
        if not isinstance(held, list) or not all(isinstance(h, str) and h in HELD for h in held):
            raise SafetyError(f"{path}: `{name}` has malformed marks {held!r}")
        tests[name] = [str(h) for h in held]
    return tests


def as_coverage(data: Mapping[str, Json], path: Path) -> Coverage:
    """A coverage snapshot's data; anything else in it fails."""
    out: Coverage = {}
    for part, lines in data.items():
        covered, total = counts(lines) if isinstance(lines, list) else (None, None)
        if covered is None or total is None:
            raise SafetyError(f"{path}: `{part}` isn't two counts: {lines!r}")
        out[part] = (covered, total)
    return out


def compare(before: Path, after: Path, renames: Sequence[tuple[str, str]], tolerance: float) -> int:
    """Compares two snapshots of one kind; prints what went wrong and what was added."""
    if not math.isfinite(tolerance) or tolerance < 0:
        raise SafetyError(f"--tolerance must be a number of points, 0 or more, not {tolerance}")
    kind, old = read(before)
    other, new = read(after)
    if kind != other:
        raise SafetyError(f"{before} holds {kind}, {after} holds {other}")
    if kind == "tests":
        suites = expected_suites()
        was = complete_tests(as_tests(old, before), suites)
        now = complete_tests(as_tests(new, after), suites)
        problems, added = compare_tests(renamed(was, renames), now)
        for name in added:
            print(f"added: {name}")
        print(f"{len(was)} tests before, {len(now)} after, {len(added)} added")
    else:
        if renames:
            raise SafetyError("--rename is for tests; coverage is compared by part")
        parts = expected_parts()
        was_covered = complete(as_coverage(old, before), parts)
        now_covered = complete(as_coverage(new, after), parts)
        problems = compare_coverage(was_covered, now_covered, tolerance)
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        print(f"{len(problems)} problems: the safety net doesn't hold", file=sys.stderr)
        return 1
    print("the safety net holds")
    return 0


def main(argv: Sequence[str]) -> int:
    """The command line."""
    if len(argv) == PAIR and argv[0] == "_collect-python":
        return _collect_python_here(Path(argv[1]))
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("snapshot").add_argument("out", type=Path)
    commands.add_parser("coverage").add_argument("out", type=Path)
    comparing = commands.add_parser("compare")
    comparing.add_argument("before", type=Path)
    comparing.add_argument("after", type=Path)
    comparing.add_argument("--rename", nargs=2, action="append", default=[], metavar=("OLD", "NEW"))
    comparing.add_argument("--tolerance", type=float, default=TOLERANCE)
    args = parser.parse_args(argv)
    taking: Mapping[str, tuple[str, Callable[[], Mapping[str, object]]]] = {
        "snapshot": ("tests", snapshot),
        "coverage": ("coverage", coverage),
    }
    try:
        if args.command in taking:
            kind, take = taking[args.command]
            data = take()
            write(args.out, kind, data)
            print(f"{len(data)} {'tests' if kind == 'tests' else 'parts'} written to {args.out}")
            return 0
        return compare(args.before, args.after, [tuple(r) for r in args.rename], args.tolerance)
    except SafetyError as error:
        print(f"test_list: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
