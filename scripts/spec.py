#!/usr/bin/env python3
"""The spec: what is true about the project now, as statements, and the map linking them.

`spec/<area>.md` holds an area's statements, one a line, written in one form only:

    - `messages/postman/binary` [decided M5.4d] (D543, DN78): The postman is a separate binary...

its id a path whose first part is the area (a topic of design/README.md), its state `built` or
`decided <step>` (`, unchecked` added where it wasn't checked against the code), its sources the
decisions its current text rests on. Besides statements a file holds only its `# <area>` title,
`## ` headings and blank lines. `spec/_map.toml` holds only `edges`, `[a, b]`: a relies on b.
Anything else in `spec/` is refused (decision 544: the spec is read strictly or not at all).

A decision is a change of the spec: `spec.py decide D<n> <id>...` names the statements it changes,
refuses an edit outside them, one declared and not made, or one not naming it in its sources,
lists the statements linked to them to re-read, and records the change in the decision's file:
`changes` (the ids) and `diff` (each changed statement's line before and after), built from the
same reading as the check, never from a separate diff.

A step that builds what was decided changes the spec too: `spec.py built <step> [<id>...]` takes
each statement decided for it to `built` (its text unchanged, `unchecked` dropped where now
checked), refuses any other edit but the statements named (each changed one naming the decision
that brings the change, a source it didn't name before), and one still decided for the step,
and records the change in the plan step (`spec_changes`, `spec_diff`) as `decide` does.

    python3 scripts/spec.py check
    python3 scripts/spec.py decide <decision> <id> [<id>...]
    python3 scripts/spec.py built <step> [<id>...]
    python3 scripts/spec.py mv <old id> <new id>
    python3 scripts/spec.py show <id>
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import textwrap
import tomllib
from dataclasses import dataclass, replace
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

ID = r"[a-z0-9-]+(?:/[a-z0-9-]+)+"
STATEMENT_ID = re.compile(ID)
STATEMENT = re.compile(
    rf"^- `(?P<id>{ID})` \[(?P<tags>[^\]]*)\] \((?P<sources>[^)]*)\): (?P<text>\S.*\S|\S)$"
)
DECISION = re.compile(r"D[1-9][0-9]*|DN[1-9][0-9]*")
STEP = re.compile(r"[A-Za-z0-9][A-Za-z0-9.-]*")  # `later`, or a step or milestone of the plan
MAP = "_map.toml"
SOURCES_ALLOWED = ("active", "note")  # what a statement may rest on
PAIR = 2  # an edge's two ends
DECIDE_ARGS = 2  # a decision and at least one statement
TITLE = re.compile(r"# [a-z0-9-]+")


class SpecError(Exception):
    """What is wrong with the spec or a change of it, naming where."""


@dataclass(frozen=True)
class Statement:
    """One statement of the spec, with the line it is written as."""

    id: str
    built: bool
    step: str
    unchecked: bool
    sources: tuple[str, ...]
    text: str
    place: str

    @property
    def area(self) -> str:
        """The area it belongs to: its file."""
        return self.id.split("/", 1)[0]

    @property
    def group(self) -> str:
        """Its sub-area, the id without its last part."""
        return self.id.rsplit("/", 1)[0]

    @property
    def line(self) -> str:
        """Its one written form."""
        state = "built" if self.built else f"decided {self.step}"
        flag = ", unchecked" if self.unchecked else ""
        return f"- `{self.id}` [{state}{flag}] ({', '.join(self.sources)}): {self.text}"


def parse_line(line: str, place: str) -> Statement:
    """A statement line, checked on its own and against its one written form."""
    match = STATEMENT.match(line)
    if match is None:
        raise SpecError(
            f"{place}: not a statement: `- `<area>/<name>` [built|decided <step>] "
            f"(<decisions>): <text>` on one line"
        )
    tags = match["tags"].split(", ")
    words = tags[0].split(" ")
    if tags[1:] not in ([], ["unchecked"]):
        raise SpecError(f"{place}: the tags are a state, then `unchecked` or nothing")
    if words == ["built"]:
        built, step = True, ""
    elif len(words) == PAIR and words[0] == "decided" and STEP.fullmatch(words[1]):
        built, step = False, words[1]
    else:
        raise SpecError(f"{place}: the state is `built` or `decided <step>`, got `{tags[0]}`")
    sources = tuple(match["sources"].split(", "))
    if not all(DECISION.fullmatch(s) for s in sources) or len(set(sources)) != len(sources):
        raise SpecError(
            f"{place}: the sources are decisions (D<n>, DN<n>), each once, separated by `, `; "
            f"got {match['sources']!r}"
        )
    statement = Statement(
        match["id"], built, step, tags[1:] == ["unchecked"], sources, match["text"], place
    )
    if statement.line != line:
        raise SpecError(f"{place}: write it as: {statement.line}")
    return statement


def parse_area(text: str, name: str) -> list[Statement]:
    """An area file's statements; any line not a title, heading, blank or statement refused."""
    found = []
    lines = text.split("\n")
    if lines[:1] != [f"# {name}"]:
        raise SpecError(f"spec/{name}.md:1: the first line is `# {name}`")
    for number, line in enumerate(lines[1:], 2):
        place = f"spec/{name}.md:{number}"
        if line == "" or re.fullmatch(r"## \S(.*\S)?", line):
            continue
        if not line.startswith("- "):
            raise SpecError(
                f"{place}: a spec file holds its title, `## ` headings, blank lines and "
                f"statements, one a line; got {line[:60]!r}"
            )
        statement = parse_line(line, place)
        if statement.area != name:
            raise SpecError(f"{place}: `{statement.id}` belongs in spec/{statement.area}.md")
        found.append(statement)
    return found


def files_of(names: list[str]) -> list[str]:
    """The area files among a folder's entries; anything but them and the map refused."""
    wrong = [n for n in names if n != MAP and not re.fullmatch(r"[a-z0-9-]+\.md", n)]
    if wrong:
        raise SpecError(f"spec/ holds `<area>.md` files and {MAP} only, got {sorted(wrong)}")
    return sorted(n for n in names if n != MAP)


def collect(texts: dict[str, str]) -> dict[str, Statement]:
    """The statements of area files by name, each id once."""
    statements: dict[str, Statement] = {}
    for name in sorted(texts):
        for statement in parse_area(texts[name], name[:-3]):
            if statement.id in statements:
                raise SpecError(
                    f"{statement.place}: `{statement.id}` is also at "
                    f"{statements[statement.id].place}"
                )
            statements[statement.id] = statement
    return statements


def read(path: Path, shown: str = "") -> str:
    """A record file's text: a readable UTF-8 regular file, no symlink; else refused, naming it."""
    shown = shown or f"spec/{path.name}"
    if path.is_symlink() or not path.is_file():
        raise SpecError(f"{shown} isn't a regular file")
    try:
        data = path.read_bytes()
    except OSError as error:
        raise SpecError(f"{shown}: {error}") from error
    # Bytes decoded as a commit's are, newlines untranslated (agy's fourth review of M5.4c2).
    return utf8(data, shown)


def utf8(data: bytes, shown: str) -> str:
    """Committed bytes as text, or refused naming them."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as error:
        raise SpecError(f"{shown}: {error}") from error
    if "\r" in text:
        raise SpecError(f"{shown}: lines end with \\n alone (no \\r): save it with LF endings")
    return text


def areas(folder: Path) -> list[str]:
    """The areas the spec has files for, statements or not."""
    if folder.is_symlink() or (folder.exists() and not folder.is_dir()):
        raise SpecError(f"{folder.name}/ isn't a folder (a symlink or a file)")
    if not folder.is_dir():
        return []
    return [n[:-3] for n in files_of([p.name for p in folder.iterdir()])]


def load(folder: Path) -> dict[str, Statement]:
    """Every statement of the spec in the working tree, by id."""
    return collect({f"{a}.md": read(folder / f"{a}.md") for a in areas(folder)})


def parse_edges(text: str) -> list[tuple[str, str]]:
    """A map's edges: (a, b), a relies on b; anything else refused."""
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise SpecError(f"spec/{MAP}: {error}") from error
    edges = data.get("edges", [])
    if set(data) - {"edges"} or not isinstance(edges, list):
        raise SpecError(f"spec/{MAP}: holds only `edges`, a list of [statement, statement]")
    if not all(
        isinstance(e, list) and len(e) == PAIR and all(isinstance(x, str) for x in e) for e in edges
    ):
        raise SpecError(f"spec/{MAP}: `edges` is a list of [statement, statement it relies on]")
    pairs = [(a, b) for a, b in edges]
    if len(set(pairs)) != len(pairs):
        raise SpecError(f"spec/{MAP}: an edge is listed twice")
    return pairs


def load_edges(folder: Path) -> list[tuple[str, str]]:
    """The map's edges in the working tree."""
    path = folder / MAP
    return parse_edges(read(path)) if path.exists() or path.is_symlink() else []


def toml_string(text: str) -> str:
    """`text` as a TOML basic string.

    JSON's escapes, kept to what TOML allows: any character written as itself but the controls,
    DEL included (agy's second review of M5.4c2: escaped astral characters broke the file).
    """
    return json.dumps(text, ensure_ascii=False).replace("\x7f", "\\u007f")


def write_edges(folder: Path, edges: list[tuple[str, str]]) -> None:
    """The map, its edges sorted and unique, one a line."""
    lines = [f"  [{toml_string(a)}, {toml_string(b)}]," for a, b in sorted(set(edges))]
    (folder / MAP).write_text(
        "# The spec's map: edges only, [a, b] read `a relies on b` (decision 544).\n"
        "edges = [\n" + "\n".join(lines) + "\n]\n"
    )


def cycle(edges: list[tuple[str, str]]) -> list[str]:
    """A cycle in the edges, as the ids along it, or none."""
    after: dict[str, list[str]] = {}
    for a, b in edges:
        after.setdefault(a, []).append(b)
    state: dict[str, int] = {}
    path: list[str] = []

    def visit(node: str) -> list[str]:
        state[node] = 1
        path.append(node)
        for nxt in after.get(node, []):
            if state.get(nxt) == 1:
                return [*path[path.index(nxt) :], nxt]
            if nxt not in state and (found := visit(nxt)):
                return found
        state[node] = 2
        path.pop()
        return []

    for node in sorted(after):
        if node not in state and (found := visit(node)):
            return found
    return []


def problems(
    statements: dict[str, Statement],
    edges: list[tuple[str, str]],
    decisions: dict[str, str],
    steps: set[str],
    areas: set[str] | None = None,
    files: list[str] | None = None,
) -> list[str]:
    """What is wrong with the spec as a whole.

    `decisions` maps each decision's id to its status (`active`, `superseded`, `dropped`, ...; a
    note's `note`); `steps` holds the plan's step and milestone ids; `areas` the design topics;
    `files` the areas the spec has files for (else those its statements name), judged by the
    files so one without statements is checked too (agy's second review of M5.4c2).
    """
    found = []
    for s in statements.values():
        for source in s.sources:
            status = decisions.get(source)
            if status is None:
                found.append(f"{s.place}: source {source} isn't a decision")
            elif status not in SOURCES_ALLOWED:
                found.append(f"{s.place}: source {source} is {status}: cite what holds now")
        if not s.built and s.step != "later" and s.step not in steps:
            found.append(f"{s.place}: step {s.step} isn't in the plan")
    if areas is not None:
        found += [
            f"spec/{a}.md: `{a}` isn't a topic of design/README.md"
            for a in sorted((set(files or ()) | {s.area for s in statements.values()}) - areas)
        ]
    for a, b in edges:
        found += [
            f"spec/{MAP}: [{a}, {b}]: `{end}` isn't a statement"
            for end in (a, b)
            if end not in statements
        ]
        if a == b:
            found.append(f"spec/{MAP}: `{a}` relies on itself")
    if loop := cycle(edges):
        found.append(
            f"spec/{MAP}: a cycle: {' -> '.join(loop)} "
            "(two statements relying on each other are one)"
        )
    return found


def git_bytes(root: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    """A git command in `root`, its output as bytes."""
    return subprocess.run(["git", "-C", str(root), *args], capture_output=True, check=False)


def git(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """A git command in `root`; callers check what they pass (`at_revision`)."""
    return subprocess.run(
        ["git", "-C", str(root), *args], capture_output=True, text=True, check=False
    )


def at_revision(root: Path, revision: str = "HEAD") -> dict[str, Statement]:
    """The spec as it was committed at `revision`; none before the first commit."""
    if not re.fullmatch(r"[A-Za-z0-9_./~^-]+", revision) or revision.startswith("-"):
        raise SpecError(f"`{revision}` isn't a revision")
    top = git(root, "rev-parse", "--show-toplevel")
    if top.returncode or Path(top.stdout.strip()).resolve() != root.resolve():
        # Only at the top is `<revision>:spec` this project's spec (agy's third review of
        # M5.4c2: a folder inside a larger repository compared with nothing).
        raise SpecError(
            f"{root} isn't the top of a git work tree: {top.stderr.strip() or top.stdout.strip()}"
        )
    if git(root, "rev-parse", "--verify", "--quiet", f"{revision}^{{commit}}").returncode:
        if revision == "HEAD" and git(root, "rev-parse", "--verify", "--quiet", "HEAD").returncode:
            return {}  # no commit yet: an empty spec
        raise SpecError(f"`{revision}` isn't a commit")
    # The entry `spec` at the top of that commit: none means no spec yet; anything but a folder
    # of regular files is refused, as in the working tree.
    entry = git(root, "ls-tree", "-z", revision, "--", "spec")
    if entry.returncode:
        raise SpecError(f"spec at {revision}: {entry.stderr.strip()}")
    if not entry.stdout:
        return {}
    mode, kind = entry.stdout.split(" ", 2)[:2]
    if kind != "tree":
        raise SpecError(f"spec at {revision} isn't a folder ({kind} {mode})")
    listed = git_bytes(root, "ls-tree", "-z", f"{revision}:spec")
    if listed.returncode:
        raise SpecError(f"spec at {revision}: {listed.stderr.decode(errors='replace')}")
    names = []
    for item in filter(None, utf8(listed.stdout, f"spec at {revision}").split("\0")):
        meta, name = item.split("\t", 1)
        if meta.split(" ")[:2] != ["100644", "blob"] and meta.split(" ")[:2] != ["100755", "blob"]:
            raise SpecError(f"spec/{name} at {revision} isn't a regular file")
        names.append(name)
    texts = {}
    for name in files_of(names):
        shown = git_bytes(root, "show", f"{revision}:spec/{name}")
        if shown.returncode:
            raise SpecError(f"spec/{name} at {revision}: {shown.stderr.decode(errors='replace')}")
        texts[name] = utf8(shown.stdout, f"spec/{name} at {revision}")
    return collect(texts)


def changes(before: dict[str, Statement], after: dict[str, Statement]) -> dict[str, str]:
    """Each statement added, changed or removed, by id: any change of its written line."""
    found = {}
    for sid in before.keys() | after.keys():
        old, new = before.get(sid), after.get(sid)
        if old is None:
            found[sid] = "added"
        elif new is None:
            found[sid] = "removed"
        elif old.line != new.line:
            found[sid] = "changed"
    return found


def check_change(
    decision: str, declared: set[str], found: dict[str, str], after: dict[str, Statement]
) -> list[str]:
    """Why a decision's change of the spec is refused.

    An edit it didn't declare, one declared and not made, a statement changed without naming it
    in its sources.
    """
    refused = [
        f"`{s}` {k}, not declared by {decision}"
        for s, k in sorted(found.items())
        if s not in declared
    ]
    refused += [
        f"`{s}` declared by {decision} but not changed" for s in sorted(declared - found.keys())
    ]
    refused += [
        f"`{s}` {found[s]} without naming {decision} in its sources"
        for s in sorted(found)
        if s in after and decision not in after[s].sources
    ]
    return refused


def neighbours(sid: str, edges: list[tuple[str, str]]) -> tuple[list[str], list[str]]:
    """What a statement relies on, and what relies on it."""
    return sorted({b for a, b in edges if a == sid}), sorted({a for a, b in edges if b == sid})


def siblings(sid: str, statements: dict[str, Statement]) -> list[str]:
    """The statements sharing a decision with `sid`.

    Neighbours without a stored edge, derived each time so they never drift (the user,
    2026-12-03: the map's edges come as steps go).
    """
    if sid not in statements:
        return []
    mine = set(statements[sid].sources)
    return sorted(o for o, s in statements.items() if o != sid and mine & set(s.sources))


def decision_file(root: Path, decision: str) -> Path:
    """The decision's file."""
    if not DECISION.fullmatch(decision):
        raise SpecError(f"`{decision}` isn't a decision (D<n>, DN<n>)")
    return root / "decisions" / f"{decision}.toml"


def diff_lines(
    found: dict[str, str], before: dict[str, Statement], after: dict[str, Statement]
) -> list[str]:
    """Each changed statement's line before (`-`) and after (`+`), in id order."""
    lines = []
    for sid in sorted(found):
        if sid in before:
            lines.append(f"-{before[sid].line}")
        if sid in after:
            lines.append(f"+{after[sid].line}")
    return lines


def record(path: Path, found: dict[str, str], lines: list[str]) -> None:
    """Appends a change of the spec to its decision's file, checked by reading it back."""
    text = read(path, f"decisions/{path.name}")
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise SpecError(f"{path.name}: {error}") from error
    if "changes" in data or "diff" in data:
        raise SpecError(
            f"{path.name} records its change already: a decision changes the spec once "
            "(remove its `changes` and `diff` to record it again)"
        )
    listed = ", ".join(toml_string(s) for s in sorted(found))
    diff = "".join(f"  {toml_string(line)},\n" for line in lines)
    written = text.rstrip("\n") + f"\nchanges = [{listed}]\ndiff = [\n{diff}]\n"
    try:
        back = tomllib.loads(written)
    except tomllib.TOMLDecodeError as error:
        raise SpecError(f"{path.name}: recording the change would break it: {error}") from error
    if back.get("changes") != sorted(found) or back.get("diff") != lines:
        raise SpecError(f"{path.name}: the recorded change doesn't read back as written")
    path.write_text(written)


def is_built_flip(old: Statement | None, new: Statement | None, step: str) -> bool:
    """`new` is `old`, decided for `step`, now built: nothing else changed (`unchecked` may go)."""
    if old is None or new is None or old.built or old.step != step or not new.built:
        return False
    flipped = replace(old, built=True, step="", unchecked=old.unchecked and new.unchecked)
    return flipped.line == new.line


def check_build(
    step: str,
    declared: set[str],
    found: dict[str, str],
    before: dict[str, Statement],
    after: dict[str, Statement],
) -> list[str]:
    """Why a step's change of the spec is refused.

    An edit that is neither one of its statements built nor declared, one declared and not
    made, one declared that another step's decision holds, one declared and changed without
    naming the decision that brings it (a source it didn't name before), a statement still
    decided for it.
    """
    refused = [
        f"`{s}` {k}, neither a statement of {step} built nor declared"
        for s, k in sorted(found.items())
        if s not in declared and not is_built_flip(before.get(s), after.get(s), step)
    ]
    refused += [
        f"`{s}` declared for {step} but not changed" for s in sorted(declared - found.keys())
    ]
    refused += [
        f"`{s}` is decided for {side.step}: that step builds it"
        for s in sorted(declared)
        for side in (before.get(s), after.get(s))
        if side is not None and not side.built and side.step not in (step, "")
    ]
    refused += [
        f"`{s}` changed without naming the decision that brings the change (a source it didn't "
        "name before)"
        for s in sorted(declared & found.keys())
        if found[s] == "changed"
        and not is_built_flip(before.get(s), after.get(s), step)
        and not set(after[s].sources) - set(before[s].sources)
    ]
    refused += [
        f"`{s}` still decided for {step}: build it, or a decision moves it to another step"
        for s, st in sorted(after.items())
        if not st.built and st.step == step
    ]
    return refused


def step_file(root: Path, step: str) -> Path:
    """The plan file holding `step`."""
    for path in sorted((root / "plan").glob("*.toml")):
        try:
            data = tomllib.loads(read(path, f"plan/{path.name}"))
        except tomllib.TOMLDecodeError as error:
            raise SpecError(f"plan/{path.name}: {error}") from error
        steps = data.get("steps", [])
        if isinstance(steps, list) and any(
            isinstance(e, dict) and e.get("id") == step for e in steps
        ):
            return path
    raise SpecError(f"`{step}` isn't a plan step")


def record_step(path: Path, step: str, found: dict[str, str], lines: list[str]) -> None:
    """Writes a step's change of the spec into its plan entry, checked by reading it back."""
    text = read(path, f"plan/{path.name}")
    data = tomllib.loads(text)
    entries = [e for e in data.get("steps", []) if e.get("id") == step]
    if any("spec_changes" in e or "spec_diff" in e for e in entries):
        raise SpecError(f"{step} records its change of the spec already")
    rows = text.split("\n")
    head = f"id = {toml_string(step)}"
    starts = [i for i, row in enumerate(rows) if row == head]
    if len(starts) != 1:
        raise SpecError(f"plan/{path.name}: `{head}` is written once, alone on its line")
    end = next((i for i in range(starts[0] + 1, len(rows)) if rows[i].startswith("[")), len(rows))
    while end > starts[0] + 1 and rows[end - 1] == "":
        end -= 1
    listed = ", ".join(toml_string(s) for s in sorted(found))
    diff = [f"  {toml_string(line)}," for line in lines]
    added = [f"spec_changes = [{listed}]", "spec_diff = [", *diff, "]"]
    written = "\n".join([*rows[:end], *added, *rows[end:]])
    try:
        back = tomllib.loads(written)
    except tomllib.TOMLDecodeError as error:
        raise SpecError(
            f"plan/{path.name}: recording the change would break it: {error}"
        ) from error
    for entry in entries:
        entry["spec_changes"], entry["spec_diff"] = sorted(found), lines
    if back != data:
        raise SpecError(f"plan/{path.name}: the recorded change doesn't read back as written")
    path.write_text(written)


def build(root: Path, step: str, declared: list[str], revision: str = "HEAD") -> str:
    """Checks and records a step's change of the spec: what it built, what it declared."""
    if not STEP.fullmatch(step) or step == "later":
        raise SpecError(f"`{step}` isn't a plan step")
    wrong = [s for s in declared if not STATEMENT_ID.fullmatch(s)]
    if wrong:
        raise SpecError(f"{step}: not statement ids: {wrong}")
    path = step_file(root, step)
    before, after = at_revision(root, revision), load(root / "spec")
    found = changes(before, after)
    if not found:
        raise SpecError(f"{step}: the spec didn't change: nothing decided for it was built")
    if refused := check_build(step, set(declared), found, before, after):
        raise SpecError(f"{step} refused:\n  " + "\n  ".join(refused))
    record_step(path, step, found, diff_lines(found, before, after))
    return f"{step} built {', '.join(f'{s} ({k})' for s, k in sorted(found.items()))}"


def decide(root: Path, decision: str, declared: list[str], revision: str = "HEAD") -> str:
    """Checks and records a decision's change of the spec; returns what to re-read."""
    path = decision_file(root, decision)
    if not path.exists() and not path.is_symlink():
        raise SpecError(f"{decision}: write its file first (decisions/{decision}.toml)")
    if not declared:
        raise SpecError(
            f"{decision}: name the statements it changes: a decision is a change of the spec"
        )
    wrong = [s for s in declared if not STATEMENT_ID.fullmatch(s)]
    if wrong:
        raise SpecError(f"{decision}: not statement ids: {wrong}")
    before, after = at_revision(root, revision), load(root / "spec")
    edges = load_edges(root / "spec")
    found = changes(before, after)
    if refused := check_change(decision, set(declared), found, after):
        raise SpecError(f"{decision} refused:\n  " + "\n  ".join(refused))
    record(path, found, diff_lines(found, before, after))
    lines = [
        f"{decision} changes {', '.join(f'{s} ({k})' for s, k in sorted(found.items()))}; re-read:"
    ]
    for sid in sorted(found):
        relies, relied = neighbours(sid, edges)
        lines.append(
            f"  {sid}: relies on {', '.join(relies) or '-'}; "
            f"relied on by {', '.join(relied) or '-'}"
        )
        # Shared sources: the old ones too (a removed statement's siblings), less those changed.
        shared = sorted((set(siblings(sid, after)) | set(siblings(sid, before))) - found.keys())
        lines.append(f"    same decisions: {', '.join(shared) or '-'}")
    return "\n".join(lines)


def move(root: Path, old: str, new: str) -> None:
    """Renames a statement, in its area file and the map."""
    folder = root / "spec"
    statements = load(folder)
    if old not in statements:
        raise SpecError(f"`{old}` isn't a statement")
    if not STATEMENT_ID.fullmatch(new):
        raise SpecError(f"`{new}` isn't a statement id: `<area>/<group>/<name>`, a-z 0-9 -")
    if new in statements:
        raise SpecError(f"`{new}` is a statement already")
    if new.split("/", 1)[0] != old.split("/", 1)[0]:
        raise SpecError(
            "a statement moves within its area; to move it to another, remove and add it"
        )
    edges = load_edges(folder)  # read before anything is written
    area = folder / f"{statements[old].area}.md"
    head = f"- `{old}` ["
    text = "\n".join(
        f"- `{new}` [{line[len(head) :]}" if line.startswith(head) else line
        for line in read(area).split("\n")
    )
    area.write_text(text)
    write_edges(folder, [(new if a == old else a, new if b == old else b) for a, b in edges])


def show(root: Path, sid: str) -> str:
    """A statement with its links."""
    statements = load(root / "spec")
    if sid not in statements:
        raise SpecError(f"`{sid}` isn't a statement")
    s = statements[sid]
    relies, relied = neighbours(sid, load_edges(root / "spec"))
    state = "built" if s.built else f"decided for {s.step}"
    return (
        f"{sid} ({state}{', unchecked' if s.unchecked else ''}; from {', '.join(s.sources)})\n"
        f"  {s.text}\n  relies on: {', '.join(relies) or '-'}\n"
        f"  relied on by: {', '.join(relied) or '-'}\n"
        f"  same decisions: {', '.join(siblings(sid, statements)) or '-'}"
    )


def written_order(statement: Statement) -> tuple[str, int]:
    """Where a statement is written: its file, then its line as a number."""
    path, _, line = statement.place.rpartition(":")
    return path, int(line) if line.isdigit() else 0


def render_area(statements: dict[str, Statement], edges: list[tuple[str, str]], area: str) -> str:
    """An area's statements for its design page, grouped, wrapped, with their links."""
    out: list[str] = []
    group = ""
    for s in sorted((s for s in statements.values() if s.area == area), key=written_order):
        if s.group != group:
            group = s.group
            out.append(f"\n### `{group}`\n")
        state = "built" if s.built else f"decided, {s.step}"
        flag = ", unchecked" if s.unchecked else ""
        relies, _ = neighbours(s.id, edges)
        tail = f" Relies on: {', '.join(f'`{r}`' for r in relies)}." if relies else ""
        body = f"- **`{s.id}`** ({state}{flag}; {', '.join(s.sources)}): {s.text}{tail}"
        out.append(textwrap.fill(body, 99, subsequent_indent="  ", break_on_hyphens=False))
    return "\n".join(out).lstrip("\n") + "\n"


def main(argv: list[str], root: Path = ROOT) -> int:
    """The command line."""
    command, *args = argv or ["check"]
    try:
        if command == "check" and not args:
            sys.path.insert(0, str(Path(__file__).resolve().parent))
            import records  # noqa: PLC0415 (the records' own reading, beside this file)

            paths = records.Paths(root)
            try:
                found = records.spec_problems(records.load(paths), paths, sys.modules[__name__])
            except (records.RecordError, OSError, UnicodeDecodeError) as error:
                print(f"the records can't be read: {error}", file=sys.stderr)
                return 1
            if found:
                print("\n".join(found), file=sys.stderr)
                return 1
            print(
                f"spec: {len(load(root / 'spec'))} statements, "
                f"{len(load_edges(root / 'spec'))} edges"
            )
        elif command == "decide" and len(args) >= DECIDE_ARGS:
            print(decide(root, args[0], args[1:]))
        elif command == "built" and args:
            print(build(root, args[0], args[1:]))
        elif command == "mv" and len(args) == PAIR:
            move(root, *args)
        elif command == "show" and len(args) == 1:
            print(show(root, args[0]))
        else:
            print(__doc__, file=sys.stderr)
            return 2
    except SpecError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
