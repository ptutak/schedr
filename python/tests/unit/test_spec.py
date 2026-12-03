"""Tests of scripts/spec.py: the spec's statements, its map, and decisions as its changes."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tomllib
from functools import lru_cache
from pathlib import Path
from types import ModuleType

import pytest

ROOT = next(p for p in Path(__file__).resolve().parents if (p / "scripts" / "spec.py").exists())


@lru_cache(maxsize=1)
def _spec() -> ModuleType:
    path = ROOT / "scripts" / "spec.py"
    found = importlib.util.spec_from_file_location("spec_tool", path)
    assert found is not None
    assert found.loader is not None
    module = importlib.util.module_from_spec(found)
    sys.modules[found.name] = module
    found.loader.exec_module(module)
    return module


BINARY_SAME = (
    "- `messages/postman/binary` [decided M5.4d] (D543, DN58): The postman is `schedr postman`, "
    "a subcommand of the same binary."
)
BINARY_APART = (
    "- `messages/postman/binary` [decided M5.4d] (D543, DN78): The postman is a separate binary, "
    "`schedr-postman`."
)
STATELESS = "- `messages/postman/stateless` [decided M5.4d] (DN58): The postman keeps no database."
PORT = "- `messages/sending/mailbox-port` [built] (DN58): The webserver serves the mailbox port."
GIT = ["-c", "user.name=t", "-c", "user.email=t@localhost"]


def _area(lines: list[str]) -> str:
    return "# messages\n\n" + "\n".join(lines) + "\n"


def _git(root: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(root), *GIT, *args], check=True, capture_output=True)


def _repo(
    tmp_path: Path, lines: list[str], edges: list[tuple[str, str]], commit: bool = True
) -> Path:
    tool = _spec()
    (tmp_path / "spec").mkdir()
    (tmp_path / "decisions").mkdir()
    (tmp_path / "spec" / "messages.md").write_text(_area(lines))
    tool.write_edges(tmp_path / "spec", edges)
    for decision in ("D543", "DN58", "DN78"):
        (tmp_path / "decisions" / f"{decision}.toml").write_text(f'title = "{decision}"\n')
    _git(tmp_path, "init", "-q")
    if commit:
        _git(tmp_path, "add", "-A")
        _git(tmp_path, "commit", "-qm", "spec")
    return tmp_path


def _edit(root: Path, old: str, new: str) -> None:
    area = root / "spec" / "messages.md"
    text = area.read_text()
    assert old in text
    area.write_text(text.replace(old, new))


def _line(*parts: str) -> str:
    return "".join(parts)


# Reading


def test_a_statement_line_is_read_with_its_state_sources_and_area() -> None:
    s = _spec().parse_line(BINARY_APART, "spec/messages.md:3")
    assert (s.id, s.area, s.group) == ("messages/postman/binary", "messages", "messages/postman")
    assert (s.built, s.step, s.unchecked, s.sources) == (False, "M5.4d", False, ("D543", "DN78"))
    assert s.line == BINARY_APART
    built = _spec().parse_line(PORT.replace("[built]", "[built, unchecked]"), "x")
    assert (built.built, built.unchecked) == (True, True)


@pytest.mark.parametrize(
    ("line", "says"),
    [
        ("- messages/postman/binary [built] (D1): x", "not a statement"),
        ("- `messages/x` [maybe] (D1): x", "the state is"),
        ("- `messages/x` [decided] (D1): x", "the state is"),
        ("- `messages/x` [] (D1): x", "the state is"),
        ("- `messages/x` [built, soon] (D1): x", "the tags are"),
        ("- `messages/x` [built, unchecked, unchecked] (D1): x", "the tags are"),
        ("- `messages/x` [built] (the user): x", "the sources are decisions"),
        ("- `messages/x` [built] (D1, ): x", "the sources are decisions"),
        ("- `messages/x` [built] (D1, D1): x", "each once"),
        ("- `messages/x` [built] (D0): x", "the sources are decisions"),
        ("- `messages/x` [built] (D1,D2): x", "the sources are decisions"),
        ("- `messages/x` [built]  (D1): x", "not a statement"),
        ("- `messages/x` [built] (D1): x ", "not a statement"),
    ],
)
def test_a_wrong_statement_line_is_refused_naming_the_rule(line: str, says: str) -> None:
    """agy's review of M5.4c2: a blank tag crashed; empty and repeated sources passed."""
    with pytest.raises(_spec().SpecError, match=says):
        _spec().parse_line(line, "spec/messages.md:1")


@pytest.mark.parametrize(
    "line",
    [
        "  - `messages/x` [built] (D1): indented",
        "* `messages/x` [built] (D1): another bullet",
        "-`messages/x` [built] (D1): no space",
        "  a line wrapped under a statement",
        "Some prose.",
    ],
)
def test_an_area_file_holds_nothing_but_its_title_headings_blanks_and_statements(
    line: str,
) -> None:
    """agy's review of M5.4c2: any other line was skipped, so an edit there passed unseen."""
    with pytest.raises(_spec().SpecError, match=r"a spec file holds"):
        _spec().parse_area(_area([PORT, line]), "messages")


def test_an_area_file_starts_with_its_title_and_takes_headings() -> None:
    with pytest.raises(_spec().SpecError, match="the first line is"):
        _spec().parse_area("# other\n" + PORT + "\n", "messages")
    assert _spec().parse_area(_area([PORT, "", "## sending", STATELESS]), "messages")


def test_a_statement_lives_in_its_areas_file_once(tmp_path: Path) -> None:
    tool = _spec()
    with pytest.raises(tool.SpecError, match=r"belongs in spec/messages\.md"):
        tool.parse_area("# state\n" + PORT + "\n", "state")
    (tmp_path / "messages.md").write_text(_area([PORT]))
    assert list(tool.load(tmp_path)) == ["messages/sending/mailbox-port"]
    (tmp_path / "messages.md").write_text(_area([PORT, PORT]))
    with pytest.raises(tool.SpecError, match="is also at"):
        tool.load(tmp_path)


def test_the_spec_folder_holds_only_area_files_and_the_map(tmp_path: Path) -> None:
    """agy's review of M5.4c2: a subfolder's file slipped past the check into a diff."""
    tool = _spec()
    (tmp_path / "messages.md").write_text(_area([PORT]))
    (tmp_path / "sub").mkdir()
    with pytest.raises(tool.SpecError, match=r"holds `<area>\.md` files"):
        tool.load(tmp_path)


@pytest.mark.parametrize(
    ("text", "says"),
    [
        ('edge = [["a/b", "c/d"]]\n', "holds only `edges`"),
        ('edges = ""\n', "holds only `edges`"),
        ("edges = {}\n", "holds only `edges`"),
        ("edges = 42\n", "holds only `edges`"),
        ("edges = [\n", r"spec/_map\.toml"),
        ('edges = [["a/b"]]\n', "a list of"),
        ('edges = [["a/b", "c/d"], ["a/b", "c/d"]]\n', "listed twice"),
    ],
)
def test_the_map_is_read_strictly(text: str, says: str) -> None:
    """agy's review of M5.4c2: a wrong key read as no edges; bad TOML crashed."""
    with pytest.raises(_spec().SpecError, match=says):
        _spec().parse_edges(text)


def test_the_map_refuses_unknown_ends_self_links_cycles_old_sources_and_areas() -> None:
    tool = _spec()
    statements = {
        s.id: s for s in (tool.parse_line(line, "x") for line in (BINARY_SAME, STATELESS, PORT))
    }
    edges = [
        ("messages/postman/binary", "messages/sending/mailbox-port"),
        ("messages/postman/stateless", "messages/postman/binary"),
    ]
    decisions = {"D543": "active", "DN58": "note"}
    assert tool.problems(statements, edges, decisions, {"M5.4d"}, {"messages"}) == []
    more = [
        ("messages/postman/binary", "messages/postman/stateless"),
        ("messages/x", "messages/x"),
    ]
    found = tool.problems(statements, [*edges, *more], {"D543": "dropped"}, set(), {"state"})
    text = "\n".join(found)
    assert "a cycle" in text
    assert "relies on itself" in text
    assert "`messages/x` isn't a statement" in text
    assert "D543 is dropped" in text, "agy's review of M5.4c2: only superseded was refused"
    assert "DN58 isn't a decision" in text
    assert "step M5.4d isn't in the plan" in text
    assert "`messages` isn't a topic" in text


# Deciding


def test_a_decision_changing_what_it_declared_is_recorded_with_its_lines(tmp_path: Path) -> None:
    """Decision 544, on DN78's real case: the record holds the exact lines changed."""
    root = _repo(
        tmp_path,
        [BINARY_SAME, STATELESS, PORT],
        [
            ("messages/postman/binary", "messages/sending/mailbox-port"),
            ("messages/postman/stateless", "messages/postman/binary"),
        ],
    )
    _edit(root, BINARY_SAME, BINARY_APART)
    said = _spec().decide(root, "DN78", ["messages/postman/binary"])
    assert "messages/postman/binary (changed)" in said
    assert (
        _line(
            "relies on messages/sending/mailbox-port; ", "relied on by messages/postman/stateless"
        )
        in said
    )
    record = tomllib.loads((root / "decisions" / "DN78.toml").read_text())
    assert record["changes"] == ["messages/postman/binary"]
    assert record["diff"] == ["-" + BINARY_SAME, "+" + BINARY_APART]


def test_an_edit_outside_what_a_decision_declared_is_refused(tmp_path: Path) -> None:
    """The slip of decision note 58: a decision declared about statelessness changing the binary."""
    root = _repo(tmp_path, [BINARY_APART, STATELESS, PORT], [])
    _edit(root, BINARY_APART, BINARY_SAME)
    _edit(root, "keeps no database.", "keeps no database at all.")
    with pytest.raises(_spec().SpecError) as refused:
        _spec().decide(root, "DN58", ["messages/postman/stateless"])
    assert "`messages/postman/binary` changed, not declared by DN58" in str(refused.value)
    assert "changes" not in (root / "decisions" / "DN58.toml").read_text()


def test_a_moved_or_reordered_statement_is_no_change_and_no_line_leaks(tmp_path: Path) -> None:
    """agy's review of M5.4c2: git's diff wrote reordered, undeclared statements into a record."""
    root = _repo(tmp_path, [BINARY_APART, STATELESS, PORT], [])
    stateless = STATELESS.replace("no database.", "none.")
    (root / "spec" / "messages.md").write_text(_area([PORT, "## postman", stateless, BINARY_APART]))
    _spec().decide(root, "DN58", ["messages/postman/stateless"])
    record = tomllib.loads((root / "decisions" / "DN58.toml").read_text())
    assert record["changes"] == ["messages/postman/stateless"]
    assert all("binary" not in line and "mailbox" not in line for line in record["diff"])


def test_a_new_area_file_is_recorded_before_it_is_added_to_git(tmp_path: Path) -> None:
    """agy's review of M5.4c2: an untracked file's statements were recorded with an empty diff."""
    root = _repo(tmp_path, [PORT], [])
    (root / "decisions" / "D9.toml").write_text('title = "billing"\n')
    invoice = "- `billing/invoice` [built] (D9): Sends invoices."
    (root / "spec" / "billing.md").write_text(f"# billing\n\n{invoice}\n")
    _spec().decide(root, "D9", ["billing/invoice"])
    record = tomllib.loads((root / "decisions" / "D9.toml").read_text())
    assert record["diff"] == ["+" + invoice]


def test_the_first_decision_of_a_repository_without_commits_is_recorded(tmp_path: Path) -> None:
    """agy's review of M5.4c2: an unborn HEAD crashed the diff."""
    root = _repo(tmp_path, [BINARY_APART], [], commit=False)
    _spec().decide(root, "DN78", ["messages/postman/binary"])
    assert "changes" in (root / "decisions" / "DN78.toml").read_text()


@pytest.mark.parametrize(
    "summary",
    [
        "summary = '''\nWrites:\nchanges = [\"a/b\"]\ninto file.\n'''\n",
        "summary = \"Uses ''' quotes.\"\n",
    ],
)
def test_a_record_never_touches_what_the_decision_says(tmp_path: Path, summary: str) -> None:
    """agy's review of M5.4c2: a regex deleted a summary's line and `'''` broke the file."""
    root = _repo(tmp_path, [BINARY_SAME], [])
    path = root / "decisions" / "DN78.toml"
    path.write_text('title = "DN78"\n' + summary)
    before = tomllib.loads(path.read_text())["summary"]
    quoted = BINARY_APART.replace("`schedr-postman`.", "`schedr-postman` ('''x''').")
    _edit(root, BINARY_SAME, quoted)
    _spec().decide(root, "DN78", ["messages/postman/binary"])
    record = tomllib.loads(path.read_text())
    assert record["summary"] == before
    assert record["diff"][1].endswith("('''x''').")


def test_a_decision_records_its_change_once(tmp_path: Path) -> None:
    """agy's review of M5.4c2: a second run appended a second `diff`, breaking the file."""
    root = _repo(tmp_path, [BINARY_SAME], [])
    _edit(root, BINARY_SAME, BINARY_APART)
    _spec().decide(root, "DN78", ["messages/postman/binary"])
    with pytest.raises(_spec().SpecError, match="records its change already"):
        _spec().decide(root, "DN78", ["messages/postman/binary"])


def test_a_change_must_name_its_decision_and_make_what_it_declared(tmp_path: Path) -> None:
    root = _repo(tmp_path, [BINARY_SAME, STATELESS, PORT], [])
    _edit(
        root,
        "(D543, DN58): The postman is `schedr postman`",
        "(D543, DN58): The postman is `x`",
    )
    with pytest.raises(_spec().SpecError) as refused:
        _spec().decide(root, "DN78", ["messages/postman/binary", "messages/postman/stateless"])
    said = str(refused.value)
    assert "without naming DN78 in its sources" in said
    assert "`messages/postman/stateless` declared by DN78 but not changed" in said
    with pytest.raises(_spec().SpecError, match="name the statements it changes"):
        _spec().decide(root, "DN78", [])
    with pytest.raises(_spec().SpecError, match="write its file first"):
        _spec().decide(root, "DN99", ["messages/postman/binary"])


@pytest.mark.parametrize(("decision", "revision"), [("../evil", "HEAD"), ("DN78", "--output=x")])
def test_a_decision_and_a_revision_are_checked_before_use(
    tmp_path: Path, decision: str, revision: str
) -> None:
    """agy's review of M5.4c2: a path in the decision, an option as the revision."""
    root = _repo(tmp_path, [BINARY_SAME], [])
    with pytest.raises(_spec().SpecError, match="isn't a"):
        _spec().decide(root, decision, ["messages/postman/binary"], revision)


# Moving, showing, rendering


def test_a_statement_moves_with_its_links_to_a_valid_id_only(tmp_path: Path) -> None:
    root = _repo(
        tmp_path,
        [BINARY_APART, STATELESS],
        [("messages/postman/stateless", "messages/postman/binary")],
    )
    tool = _spec()
    tool.move(root, "messages/postman/binary", "messages/postman/program")
    assert "messages/postman/program" in tool.load(root / "spec")
    assert tool.load_edges(root / "spec") == [
        ("messages/postman/stateless", "messages/postman/program")
    ]
    with pytest.raises(tool.SpecError, match="within its area"):
        tool.move(root, "messages/postman/program", "state/program")
    for wrong in ("Messages/Program", "messages", "messages/a b"):
        with pytest.raises(tool.SpecError, match="isn't a statement id"):
            tool.move(root, "messages/postman/program", wrong)
    shown = tool.show(root, "messages/postman/stateless")
    assert "relies on: messages/postman/program" in shown


def test_an_area_renders_grouped_with_its_links_in_written_order() -> None:
    tool = _spec()
    statements = {
        s.id: s
        for s in (
            tool.parse_line(STATELESS, "spec/messages.md:10"),
            tool.parse_line(BINARY_APART, "spec/messages.md:2"),
            tool.parse_line(PORT, "spec/messages.md:12"),
        )
    }
    edges = [("messages/postman/stateless", "messages/postman/binary")]
    page = tool.render_area(statements, edges, "messages")
    assert "### `messages/postman`" in page
    assert "**`messages/postman/stateless`** (decided, M5.4d; DN58)" in page
    assert "Relies on: `messages/postman/binary`." in " ".join(page.split()), "wrapped"
    assert page.index("postman/binary") < page.index("postman/stateless"), "line 2 before 10"


def test_the_map_is_written_escaped_and_read_back(tmp_path: Path) -> None:
    edges = [("messages/a", 'messages/b"c')]
    _spec().write_edges(tmp_path, edges)
    assert _spec().load_edges(tmp_path) == edges
    assert json.dumps('messages/b"c') in (tmp_path / "_map.toml").read_text()


def test_an_area_file_without_statements_is_judged_by_its_name() -> None:
    """agy's second review of M5.4c2: a file of headings alone escaped the topics check."""
    tool = _spec()
    assert tool.problems({}, [], {}, set(), {"messages"}, ["messages"]) == []
    assert tool.problems({}, [], {}, set(), {"messages"}, ["messages", "not-a-topic"]) == [
        "spec/not-a-topic.md: `not-a-topic` isn't a topic of design/README.md"
    ]


def test_decide_outside_a_git_work_tree_is_refused(tmp_path: Path) -> None:
    """agy's second review of M5.4c2: no repository read as an empty spec, a change as added."""
    (tmp_path / "spec").mkdir()
    (tmp_path / "decisions").mkdir()
    (tmp_path / "spec" / "messages.md").write_text(_area([BINARY_APART]))
    (tmp_path / "decisions" / "DN78.toml").write_text('title = "DN78"\n')
    with pytest.raises(_spec().SpecError, match="isn't the top of a git work tree"):
        _spec().decide(tmp_path, "DN78", ["messages/postman/binary"])


def test_any_character_is_recorded_and_read_back(tmp_path: Path) -> None:
    """agy's second review of M5.4c2: an astral character was escaped as TOML refuses it."""
    root = _repo(tmp_path, [BINARY_SAME], [])
    _edit(root, BINARY_SAME, BINARY_APART.replace("`schedr-postman`.", "`schedr-postman` 🚀\x7f."))
    _spec().decide(root, "DN78", ["messages/postman/binary"])
    record = tomllib.loads((root / "decisions" / "DN78.toml").read_text())
    assert record["diff"][1].endswith("🚀\x7f.")


def test_a_folder_or_unreadable_file_in_the_spec_is_refused(tmp_path: Path) -> None:
    """agy's second review of M5.4c2: a folder named like an area file crashed the check."""
    tool = _spec()
    (tmp_path / "messages.md").mkdir()
    with pytest.raises(tool.SpecError, match="isn't a regular file"):
        tool.load(tmp_path)
    (tmp_path / "messages.md").rmdir()
    (tmp_path / "messages.md").write_bytes(b"# messages\n\xff\n")
    with pytest.raises(tool.SpecError, match=r"spec/messages\.md"):
        tool.load(tmp_path)


def test_mv_writes_nothing_when_the_map_cant_be_read(tmp_path: Path) -> None:
    """agy's second review of M5.4c2: the area file was rewritten before the map failed."""
    root = _repo(tmp_path, [BINARY_APART], [])
    (root / "spec" / "_map.toml").write_text("edges = [\n")
    before = (root / "spec" / "messages.md").read_text()
    with pytest.raises(_spec().SpecError):
        _spec().move(root, "messages/postman/binary", "messages/postman/program")
    assert (root / "spec" / "messages.md").read_text() == before


def test_the_command_line_checks_decides_moves_and_shows(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _repo(tmp_path, [BINARY_SAME, STATELESS], [])
    tool = _spec()
    _edit(root, BINARY_SAME, BINARY_APART)
    assert tool.main(["decide", "DN78", "messages/postman/binary"], root) == 0
    assert tool.main(["show", "messages/postman/binary"], root) == 0
    assert tool.main(["mv", "messages/postman/binary", "messages/postman/program"], root) == 0
    assert tool.main(["show", "messages/postman/nothing"], root) == 1
    assert tool.main(["what"], root) == 2
    out = capsys.readouterr()
    assert "messages/postman/program" not in out.err
    assert "isn't a statement" in out.err


def test_decide_in_a_folder_inside_a_larger_repository_is_refused(tmp_path: Path) -> None:
    """agy's third review of M5.4c2: a spec below the top compared with nothing."""
    _git(tmp_path, "init", "-q")
    inner = tmp_path / "sub"
    inner.mkdir()
    (inner / "spec").mkdir()
    (inner / "decisions").mkdir()
    (inner / "spec" / "messages.md").write_text(_area([BINARY_APART]))
    (inner / "decisions" / "DN78.toml").write_text('title = "DN78"\n')
    with pytest.raises(_spec().SpecError, match="isn't the top of a git work tree"):
        _spec().decide(inner, "DN78", ["messages/postman/binary"])


def test_a_committed_spec_that_isnt_a_folder_of_regular_files_is_refused(tmp_path: Path) -> None:
    """agy's third review of M5.4c2: a symlinked spec at HEAD read as none, an edit as added."""
    root = _repo(tmp_path, [BINARY_SAME], [])
    (root / "real").mkdir()
    _git(root, "mv", "spec", "real/spec")
    (root / "spec").symlink_to("real/spec")
    _git(root, "add", "-A")
    _git(root, "commit", "-qm", "spec as a link")
    with pytest.raises(_spec().SpecError, match="isn't a folder"):
        _spec().at_revision(root)
    with pytest.raises(_spec().SpecError, match="isn't a folder"):
        _spec().load(root / "spec")


def test_spec_check_reports_unreadable_records_without_a_traceback(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """agy's third review of M5.4c2: the check's command line untested."""
    tool = _spec()
    assert tool.main(["check"], ROOT) == 0
    root = _repo(tmp_path, [BINARY_APART], [])
    (root / "decisions" / "D543.toml").write_bytes(b'title = "\xff"\n')
    assert tool.main(["check"], root) == 1
    assert "can't be read" in capsys.readouterr().err


def test_a_file_with_windows_line_endings_is_refused_alike_in_the_tree_and_a_commit(
    tmp_path: Path,
) -> None:
    """agy's fourth review of M5.4c2: the tree dropped `\\r`, a commit kept it, so they differed."""
    root = _repo(tmp_path, [BINARY_SAME], [])
    area = root / "spec" / "messages.md"
    area.write_bytes(area.read_bytes().replace(b"\n", b"\r\n"))
    with pytest.raises(_spec().SpecError, match="LF endings"):
        _spec().load(root / "spec")
    _git(root, "add", "-A")
    _git(root, "commit", "-qm", "crlf")
    with pytest.raises(_spec().SpecError, match="LF endings"):
        _spec().at_revision(root)


def test_a_step_may_be_any_plan_step_or_milestone_name() -> None:
    """agy's fourth review of M5.4c2: `1.0.0` and `M3-review` were refused as steps."""
    for step in ("1.0.0", "M3-review", "M5.4d", "later"):
        line = f"- `runs/x` [decided {step}] (D1): x"
        assert _spec().parse_line(line, "x").step == step


def test_a_committed_file_name_that_isnt_utf8_is_refused(tmp_path: Path) -> None:
    """agy's fourth review of M5.4c2: it crashed while the files' text was refused."""
    root = _repo(tmp_path, [BINARY_SAME], [])
    with open(bytes(root / "spec") + b"/bad\xff.md", "w") as stray:
        stray.write("x")
    _git(root, "add", "-A")
    _git(root, "commit", "-qm", "bad name")
    with pytest.raises(_spec().SpecError, match="spec at HEAD"):
        _spec().at_revision(root)


def test_a_spec_that_is_a_symlink_or_holds_one_is_refused(tmp_path: Path) -> None:
    """agy's fourth review of M5.4c2: these guards were untested."""
    tool = _spec()
    real = tmp_path / "real"
    real.mkdir()
    (real / "messages.md").write_text(_area([PORT]))
    (tmp_path / "spec").symlink_to(real)
    with pytest.raises(tool.SpecError, match="isn't a folder"):
        tool.areas(tmp_path / "spec")
    folder = tmp_path / "folder"
    folder.mkdir()
    (folder / "messages.md").symlink_to(real / "messages.md")
    with pytest.raises(tool.SpecError, match="isn't a regular file"):
        tool.load(folder)


def test_statements_sharing_a_decision_are_listed_to_re_read(tmp_path: Path) -> None:
    """The user, 2026-12-03 (option A): with no edges, the same decisions still name neighbours."""
    root = _repo(tmp_path, [BINARY_SAME, STATELESS, PORT], [])
    _edit(root, "keeps no database.", "keeps no database at all.")
    _edit(root, "(DN58): The postman keeps", "(DN58, DN78): The postman keeps")
    said = _spec().decide(root, "DN78", ["messages/postman/stateless"])
    assert "same decisions: messages/postman/binary, messages/sending/mailbox-port" in said
    shown = _spec().show(root, "messages/sending/mailbox-port")
    assert "same decisions: messages/postman/binary, messages/postman/stateless" in shown


def test_a_removed_statement_is_recorded_when_declared_and_refused_when_not(
    tmp_path: Path,
) -> None:
    """agy's fifth review of M5.4c2: removal untested."""
    root = _repo(tmp_path, [BINARY_SAME, STATELESS, PORT], [])
    _edit(root, STATELESS + "\n", "")
    with pytest.raises(
        _spec().SpecError, match="`messages/postman/stateless` removed, not declared"
    ):
        _spec().decide(root, "DN78", ["messages/postman/binary"])
    said = _spec().decide(root, "DN78", ["messages/postman/stateless"])
    assert "messages/postman/stateless (removed)" in said
    record = tomllib.loads((root / "decisions" / "DN78.toml").read_text())
    assert record["diff"] == ["-" + STATELESS]


def test_spec_check_fails_on_a_broken_spec(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """agy's fifth review of M5.4c2: the check's failing exit untested."""
    root = tmp_path / "project"
    for name in ("scripts", "design", "decisions", "plan", "questions", "bugs", "notes"):
        if (ROOT / name).exists():
            (root / name).parent.mkdir(exist_ok=True)
            (root / name).symlink_to(ROOT / name)
    (root / "spec").mkdir()
    (root / "spec" / "messages.md").write_text("# messages\nstray\n")
    assert _spec().main(["check"], root) == 1
    assert "a spec file holds" in capsys.readouterr().err


PLAN = """title = "M5"
order = 5
done_when = "x"

[[steps]]
id = "M5.4d"
title = "the postman"
scope = "x"
done_when = "x"
status = "planned"

[[steps]]
id = "M5.4e"
title = "the buses"
scope = "x"
done_when = "x"
status = "planned"
"""
LEASE = "- `messages/postman/lease` [decided M5.4d] (DN80): The fetch takes the lease."
BUS = "- `messages/bus/drivers` [decided M5.4e] (D543): Two bus drivers."


def _planned(tmp_path: Path, lines: list[str]) -> Path:
    (tmp_path / "plan").mkdir()
    (tmp_path / "plan" / "M5.toml").write_text(PLAN)
    return _repo(tmp_path, lines, [])


def _built(line: str) -> str:
    return line.replace("[decided M5.4d]", "[built]")


def test_a_step_builds_its_statements_and_records_the_change_in_its_plan_entry(
    tmp_path: Path,
) -> None:
    """The user, 2026-12-03 (option A): a build changes the spec as a decision does, recorded."""
    root = _planned(tmp_path, [STATELESS, LEASE, PORT, BUS])
    _edit(root, STATELESS, _built(STATELESS))
    _edit(root, LEASE, _built(LEASE))
    _edit(root, "serves the mailbox port.", "serves the mailbox port and `GET /listening`.")
    with pytest.raises(_spec().SpecError, match="without naming the decision that brings"):
        _spec().build(root, "M5.4d", ["messages/sending/mailbox-port"])
    _edit(root, "[built] (DN58): The webserver", "[built] (DN58, DN80): The webserver")
    said = _spec().build(root, "M5.4d", ["messages/sending/mailbox-port"])
    assert "messages/postman/lease (changed)" in said
    plan = tomllib.loads((root / "plan" / "M5.toml").read_text())
    entry, other = plan["steps"]
    assert entry["spec_changes"] == [
        "messages/postman/lease",
        "messages/postman/stateless",
        "messages/sending/mailbox-port",
    ]
    assert entry["spec_diff"][:2] == ["-" + LEASE, "+" + _built(LEASE)]
    assert "spec_changes" not in other
    assert plan["title"] == "M5"
    with pytest.raises(_spec().SpecError, match="records its change of the spec already"):
        _spec().build(root, "M5.4d", ["messages/sending/mailbox-port"])


def test_a_build_refuses_what_it_neither_built_nor_declared(tmp_path: Path) -> None:
    root = _planned(tmp_path, [STATELESS, LEASE, PORT, BUS])
    _edit(root, STATELESS, _built(STATELESS))
    _edit(root, LEASE, _built(LEASE).replace("takes the lease.", "takes it."))
    _edit(root, "serves the mailbox port.", "serves it.")
    with pytest.raises(_spec().SpecError) as refused:
        _spec().build(root, "M5.4d", ["messages/bus/drivers"])
    said = str(refused.value)
    assert "`messages/postman/lease` changed, neither a statement of M5.4d built" in said
    assert "`messages/sending/mailbox-port` changed, neither" in said
    assert "`messages/bus/drivers` declared for M5.4d but not changed" in said
    assert "`messages/bus/drivers` is decided for M5.4e" in said
    assert "spec_changes" not in (root / "plan" / "M5.toml").read_text()


def test_a_build_leaves_none_of_its_statements_decided(tmp_path: Path) -> None:
    root = _planned(tmp_path, [STATELESS, LEASE, PORT])
    _edit(root, STATELESS, _built(STATELESS))
    still = r"`messages/postman/lease` still decided for M5\.4d"
    with pytest.raises(_spec().SpecError, match=still):
        _spec().build(root, "M5.4d", [])


def test_a_built_statement_may_drop_unchecked_and_nothing_else(tmp_path: Path) -> None:
    unchecked = LEASE.replace("[decided M5.4d]", "[decided M5.4d, unchecked]")
    root = _planned(tmp_path, [unchecked])
    _edit(root, unchecked, _built(LEASE))
    assert "lease (changed)" in _spec().build(root, "M5.4d", [])
    tool = _spec()
    old = tool.parse_line(LEASE, "x")
    assert not tool.is_built_flip(
        old, tool.parse_line(_built(LEASE).replace("(DN80)", "(DN79)"), "x"), "M5.4d"
    )
    assert not tool.is_built_flip(old, tool.parse_line(_built(LEASE), "x"), "M5.4e")


def test_a_build_names_a_real_step(tmp_path: Path) -> None:
    root = _planned(tmp_path, [LEASE])
    _edit(root, LEASE, _built(LEASE))
    for step in ("M9.9", "later"):
        with pytest.raises(_spec().SpecError, match="isn't a plan step"):
            _spec().build(root, step, [])
