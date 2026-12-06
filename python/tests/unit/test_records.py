"""The records (plan, decisions, questions) are checked and their views generated."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from functools import lru_cache
from pathlib import Path
from types import ModuleType

import pytest

# The project's root: the nearest folder above holding `scripts/records.py` (schedr keeps its tests
# at python/tests/unit/, a project set up by the project-docs skill at tests/).
ROOT = next(p for p in Path(__file__).resolve().parents if (p / "scripts" / "records.py").exists())
README = "| Topic | Covers |\n|---|---|\n| `runs` | runs |\n| `chained-runs` | chains |\n"


@lru_cache(maxsize=1)
def records() -> ModuleType:
    """Load scripts/records.py."""
    path = ROOT / "scripts" / "records.py"
    spec = importlib.util.spec_from_file_location("records", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    # Registered first: its dataclass looks its module up while it is created.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def decision(status: str = "active", topic: str = "runs", **extra: str) -> str:
    """A decision's file."""
    fields = {
        "title": '"a title"',
        "date": "2026-11-08",
        "by": '"user"',
        "status": f'"{status}"',
        "topic": f'"{topic}"',
        "summary": "'''\nwhat holds.\n'''",
        "history": '"archive/PROJECT.md: Runs"',
        "step": '"S1"',
        **extra,
    }
    return "".join(f"{key} = {value}\n" for key, value in fields.items())


def question(status: str = "open", **extra: str) -> str:
    """A question's file."""
    fields = {
        "title": '"Which way?"',
        "asked": "2026-11-08",
        "topic": '"runs"',
        "status": f'"{status}"',
        "proposal": '"this way"',
        "history": '"archive/PROJECT.md: Open questions"',
        **extra,
    }
    return "".join(f"{key} = {value}\n" for key, value in fields.items())


PLAN = """title = "First"
order = 1
done_when = "it runs"
notes = "How it was planned."

[[steps]]
id = "S1"
title = "Built one"
scope = "the first part"
done_when = "a test passes"
status = "done"
done = 2026-11-01
commits = ["abc1234"]

[[steps]]
id = "S2"
title = "Planned one"
scope = "the second part"
done_when = "another passes"
status = "planned"

[[steps]]
id = "S3"
title = "After it"
scope = "the third"
done_when = "a third passes"
status = "planned"
"""


def project(
    tmp_path: Path,
    decisions: dict[int, str],
    questions: dict[int, str] | None = None,
    plan: str = PLAN,
    next_decision: int | None = None,
) -> ModuleType:
    """A project folder at `tmp_path`; returns the module, `tmp_path` holds the files."""
    for folder in ("plan", "decisions", "questions", "design"):
        (tmp_path / folder).mkdir()
    (tmp_path / "design" / "README.md").write_text(README)
    (tmp_path / "plan" / "M1.toml").write_text(plan)
    (tmp_path / "plan" / "README.md").write_text("# The plan\n\nIts rules.\n")
    for number, text in decisions.items():
        (tmp_path / "decisions" / f"D{number}.toml").write_text(text)
    upto = next_decision if next_decision is not None else max(decisions, default=0) + 1
    (tmp_path / "decisions" / "next-id").write_text(f"D{upto}\n")
    for number, text in (questions or {}).items():
        (tmp_path / "questions" / f"Q{number}.toml").write_text(text)
    (tmp_path / "questions" / "next-id").write_text(f"Q{max(questions or {0: ''}) + 1}\n")
    return records()


def load(tmp_path: Path) -> object:
    """The records at `tmp_path`."""
    return records().load(records().Paths(tmp_path))


def test_decisions_load_by_number_and_their_state_comes_from_the_plan(tmp_path: Path) -> None:
    project(
        tmp_path,
        {
            1: decision(),
            2: decision(status="superseded", superseded_by="3"),
            3: decision(topic="chained-runs", step='"S2"'),
            4: decision(step='"n/a"'),
            5: decision(step='"later"'),
        },
    )
    loaded = load(tmp_path)
    assert [d.number for d in loaded.decisions] == [1, 2, 3, 4, 5]
    states = [loaded.state(d) for d in loaded.decisions]
    assert states == [
        "built S1",
        "superseded by D3",
        "planned (S2)",
        "rule",
        "planned (later)",
    ]
    text = records().render_decisions(loaded)
    assert text.index("| D3 |") < text.index("| D1 |")
    assert "### chained-runs\n\n- D3: a title" in text
    assert "- D2:" not in text


@pytest.mark.parametrize(
    ("files", "message"),
    [
        ({1: decision(status="maybe")}, "`status` is one of"),
        ({1: decision(topic="nowhere")}, "topic `nowhere`"),
        ({1: decision(status="superseded")}, "exactly when the status is `superseded`"),
        ({1: decision(superseded_by="1")}, "exactly when"),
        ({1: decision(status="superseded", superseded_by="9")}, "superseded by D9, unknown"),
        ({1: decision(by='"someone"')}, "`by` is one of"),
        ({1: decision(date='"2026-11-08"')}, "`date` is a date"),
        ({1: decision(colour='"red"')}, "unknown ['colour']"),
        ({1: decision(code='"a/path"')}, "`code` is a list"),
        ({1: decision(checked='"2026-11-09"')}, "`checked` is a date"),
        ({1: decision(step='"S9"')}, "step S9 isn't a step or milestone"),
        ({1: decision(step='""')}, "names its `step`"),
        ({1: decision(also='["nowhere"]')}, "`also` names"),
        ({1: decision(also='["runs"]')}, "`also` names"),
        ({1: decision(), 3: decision()}, "no file for D2"),
    ],
)
def test_a_wrong_decision_is_refused_saying_why(
    tmp_path: Path, files: dict[int, str], message: str
) -> None:
    module = project(tmp_path, files)
    with pytest.raises(module.RecordError, match=message.replace("[", r"\[")):
        load(tmp_path)


def test_next_id_must_be_past_every_file(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()}, next_decision=1)
    with pytest.raises(module.RecordError, match="next-id says D1"):
        load(tmp_path)


def test_a_dropped_decision_needs_no_step(tmp_path: Path) -> None:
    project(tmp_path, {1: decision(status="dropped").replace('step = "S1"\n', "")})
    assert load(tmp_path).decisions[0].step == ""


@pytest.mark.parametrize(
    ("plan", "message"),
    [
        (PLAN.replace('status = "done"', 'status = "half"'), "`status` is one of"),
        (PLAN.replace("done = 2026-11-01\n", ""), "`done` .* exactly when"),
        (PLAN.replace('id = "S3"', 'id = "S1"'), "S1 is used twice"),
        (PLAN.replace('id = "S3"', 'id = "n/a"'), "reserved"),
        (PLAN.replace('scope = "the third"\n', ""), "missing \\['scope'\\]"),
    ],
)
def test_a_wrong_plan_is_refused_saying_why(tmp_path: Path, plan: str, message: str) -> None:
    module = project(tmp_path, {1: decision()}, plan=plan)
    with pytest.raises(module.RecordError, match=message):
        load(tmp_path)


def test_the_plan_renders_with_the_next_step_and_each_steps_decisions(tmp_path: Path) -> None:
    project(tmp_path, {1: decision(), 2: decision(step='"S2"')})
    loaded = load(tmp_path)
    assert loaded.next_step.id == "S2"
    text = records().render_plan(loaded, tmp_path / "plan" / "README.md")
    assert "# The plan\n\nIts rules.\n\n**Next:** S2, Planned one." in text
    assert (
        "## M1: First\n\n**Done when:** it runs Scope, criteria and notes: `plan/M1.toml`." in text
    )
    assert "| S1 | Built one | done 2026-11-01 | D1 |" in text
    assert "| S2 | Planned one | **next** | D2 |" in text
    assert "How it was planned." not in text


def test_the_next_step_skips_a_whole_whose_parts_are_planned(tmp_path: Path) -> None:
    plan = PLAN.replace('id = "S3"', 'id = "S2a"\npart_of = "S2"')
    project(tmp_path, {1: decision()}, plan=plan)
    loaded = load(tmp_path)
    assert loaded.next_step.id == "S2a"
    assert [s.id for s in loaded.planned_steps] == ["S2a"]


def test_a_part_of_an_unknown_step_is_refused(tmp_path: Path) -> None:
    module = project(
        tmp_path, {1: decision()}, plan=PLAN.replace('id = "S3"', 'id = "S3"\npart_of = "S9"')
    )
    with pytest.raises(module.RecordError, match="part of S9, unknown"):
        load(tmp_path)


@pytest.mark.parametrize(
    ("file", "message"),
    [
        (question(status="decided"), "exactly when the status is `decided`"),
        (question(status="decided", decided_by="7"), "decided by D7, unknown"),
        (question(topic='"nowhere"'), "topic `nowhere`"),
    ],
)
def test_a_wrong_question_is_refused(tmp_path: Path, file: str, message: str) -> None:
    module = project(tmp_path, {1: decision()}, {1: file})
    with pytest.raises(module.RecordError, match=message):
        load(tmp_path)


def test_open_questions_lead_decisions_md(tmp_path: Path) -> None:
    project(
        tmp_path, {1: decision()}, {1: question(), 2: question(status="decided", decided_by="1")}
    )
    text = records().render_decisions(load(tmp_path))
    assert "## Open questions\n\n| # |" in text
    assert "| Q1 | 2026-11-08 | runs | Which way? | this way |" in text
    assert "| Q2 |" not in text


BLOCKS = ("current", "decisions", "code", "questions", "details")


def page(module: ModuleType, title: str) -> str:
    """A design page with the generated blocks, holding stale text."""
    blocks = "".join(
        f"## {block}\n\n{module.begin(block)}stale\n{module.end(block)}\n" for block in BLOCKS
    )
    return f"# {title}\n\n## Overview\n\nHand-written.\n\n{blocks}"


def test_a_design_pages_blocks_are_generated_between_markers(tmp_path: Path) -> None:
    module = project(
        tmp_path,
        {
            1: decision(code='["a.rs"]', section='"Waiting"', history='"JOURNAL.md#D1"'),
            2: decision(status="superseded", superseded_by="3", code='["old.rs"]'),
            3: decision(topic="chained-runs", also='["runs"]', step='"S2"', code='["a.rs"]'),
            4: decision(step='"n/a"'),
            5: decision(step='"S2"', section='"Waiting"', summary="'''\nwaits\nlonger.\n'''"),
        },
        {1: question()},
    )
    (tmp_path / "JOURNAL.md").write_text('# Journal\n\n## 2026-11-08: runs\n\n<a id="D1"></a>x\n')
    (tmp_path / "design" / "runs.md").write_text(page(module, "Runs"))
    out = module.views(load(tmp_path), module.Paths(tmp_path))
    text = out[tmp_path / "design" / "runs.md"]
    # Active decisions by section (oldest first, unsectioned last); built and rules unmarked.
    assert (
        module.begin("current") + "### Waiting\n\n"
        "- **a title** (D1): what holds.\n"
        "- **a title** (D5, planned (S2)): waits longer.\n\n"
        "### Other\n\n- **a title** (D4): what holds.\n\n"
        "### From other topics\n\n- a title (D3, `chained-runs`; planned (S2))\n"
        + module.end("current")
    ) in text
    # Only what no longer holds is listed by state.
    assert (
        module.begin("decisions") + "- D2 (superseded by D3): a title\n" + module.end("decisions")
    ) in text
    # Only active decisions' code, each path once with its decisions.
    assert module.begin("code") + "- `a.rs` (D1, D3)\n" + module.end("code") in text
    assert "- Q1: Which way? Proposal: this way\n" in text
    assert "Hand-written." in text
    assert "changing this:\n\n- JOURNAL.md: D1\n" + module.end("details") in text


def test_a_long_summary_is_wrapped_inside_its_item(tmp_path: Path) -> None:
    long = " ".join(["word"] * 40)
    module = project(tmp_path, {1: decision(summary=f"'''\n{long}\n'''")})
    current = module.design_blocks(load(tmp_path), "runs")["current"]
    lines = current.splitlines()
    assert all(len(line) <= 100 for line in lines)
    assert lines[3].startswith("  word")


def test_a_topic_without_a_hand_page_gets_a_whole_generated_page(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision(section='"Waiting"')})
    out = module.views(load(tmp_path), module.Paths(tmp_path))
    text = out[tmp_path / "design" / "runs.md"]
    assert text.startswith("# runs\n\nRuns.\n\nGenerated by `make records`")
    assert "## Current\n\n### Waiting\n\n- **a title** (D1): what holds.\n" in text
    assert "## Replaced\n\nNone.\n" in text
    # Every topic of the README gets one.
    assert (tmp_path / "design" / "chained-runs.md") in out


def test_a_hand_page_missing_a_block_is_refused(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    marker = module.begin("current") + module.end("current")
    (tmp_path / "design" / "runs.md").write_text(f"# Runs\n\n{marker}")
    with pytest.raises(module.RecordError, match="marker lines of `decisions`"):
        module.views(load(tmp_path), module.Paths(tmp_path))


def test_unverified_claims_are_shown_on_the_page_and_counted(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision(unverified='["it retries"]'), 2: decision()})
    loaded = load(tmp_path)
    current = module.design_blocks(loaded, "runs")["current"]
    assert "what holds. *Not found in the code yet:* it retries." in " ".join(current.split())
    assert "## Unverified claims\n\nActive decisions with a claim" in module.render_decisions(
        loaded
    )
    assert ": D1.\n" in module.render_decisions(loaded)


def test_a_summary_naming_something_not_in_the_code_is_refused(tmp_path: Path) -> None:
    module = project(
        tmp_path,
        {
            1: decision(summary="'''\nUses `run_dag` and `gone_name`.\n'''"),
            # Planned: not built yet, so its names needn't exist.
            2: decision(step='"S2"', summary="'''\nAdds `later_name`.\n'''"),
            3: decision(summary="'''\nSays `odd_name`.\n'''", unverified='["odd_name works"]'),
            4: decision(summary="'''\nSet `SCHEDR_HIDDEN__WEBSERVER__REFRESH`.\n'''"),
        },
    )
    code = tmp_path / "a.py"
    code.write_text("def run_dag(): ...\nwebserver = refresh = 1\n")
    (tmp_path / "design" / "notes.md").write_text("gone_name\n")
    found = module.unknown_names(load(tmp_path), [code, tmp_path / "design" / "notes.md"], tmp_path)
    assert found == [
        "D1: its summary names `gone_name`, not in the code: correct it, or list the claim in"
        " `unverified`"
    ]


def git_repository(tmp_path: Path) -> None:
    """`tmp_path` as a git repository with one commit of what it holds."""
    for command in (
        ["init", "-q"],
        ["add", "-A"],
        ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "first"],
    ):
        subprocess.run(["git", *command], cwd=tmp_path, check=True)


def test_affected_lists_the_decisions_whose_code_changed(tmp_path: Path) -> None:
    module = project(
        tmp_path,
        {
            1: decision(code='["a.rs::run"]'),
            2: decision(code='["b.rs"]'),
            3: decision(status="dropped", code='["a.rs"]'),
        },
    )
    (tmp_path / "a.rs").write_text("fn run() {}\n")
    (tmp_path / "b.rs").write_text("\n")
    git_repository(tmp_path)
    (tmp_path / "a.rs").write_text("fn run() { todo!() }\n")
    changed = module.changed_files(tmp_path, "HEAD")
    assert changed == {"a.rs"}
    assert module.affected(load(tmp_path), changed) == ["D1 (built S1): a title [a.rs::run]"]


def test_stale_lists_decisions_changed_after_their_check(tmp_path: Path) -> None:
    module = project(
        tmp_path,
        {
            1: decision(code='["a.rs"]', checked="2000-01-01"),
            2: decision(code='["a.rs"]', checked="2999-01-01"),
            3: decision(code='["a.rs"]'),
            4: decision(),
        },
    )
    (tmp_path / "a.rs").write_text("\n")
    git_repository(tmp_path)
    assert module.stale(load(tmp_path), tmp_path) == [
        "D1: checked 2000-01-01, changed since [a.rs]",
        "D3: never checked [a.rs]",
    ]


STATUS_NOTES = """updated = 2026-11-09
in_progress = ["half of S2"]
rules = ["ask first"]
colleagues = "Codex 10%."
resume = "claude --resume x"
"""


def test_status_md_is_written_whole_from_the_records_and_status_toml(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision(step='"S2"')}, {1: question()})
    (tmp_path / "status.toml").write_text(STATUS_NOTES)
    (tmp_path / "JOURNAL.md").write_text(
        '# Journal\n\n### <a id="D1"></a>2026-11-08: the first choice (decision 1)\n'
    )
    text = module.views(load(tmp_path), module.Paths(tmp_path))[tmp_path / "STATUS.md"]
    assert "## Now (2026-11-09)\n\n- **Milestone:** M1, First.\n" in text
    assert (
        "## Recent\n\n- D1 (2026-11-08): the first choice\n- S1 (2026-11-01): Built one\n" in text
    )
    assert "## In progress\n\n- half of S2\n" in text
    assert "## Waiting for the user\n\nNothing.\n" in text
    assert "## Rules in force\n\n- ask first\n" in text
    assert text.endswith("Codex 10%.\n\nResume this session with:\n\nclaude --resume x\n")


def test_status_toml_refuses_unknown_fields(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    (tmp_path / "status.toml").write_text(STATUS_NOTES + 'mood = "good"\n')
    with pytest.raises(module.RecordError, match="unknown fields"):
        module.views(load(tmp_path), module.Paths(tmp_path))


JOURNAL = '# Journal\n\n### <a id="D1"></a>2026-11-08: a choice (decision 1)\n\nWhy.\n'


def test_a_decision_note_is_numbered_on_and_shown_under_its_decision(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    (tmp_path / "JOURNAL.md").write_text(JOURNAL)
    paths = module.Paths(tmp_path)
    first = module.new_decision_note(paths, "D1", "corrects", "the branch deleted")
    second = module.new_decision_note(paths, "D1", "adds", "built so")
    assert [first.name, second.name] == ["DN1.toml", "DN2.toml"]
    journal = (tmp_path / "JOURNAL.md").read_text()
    assert ": the branch deleted (decision note 1; corrects D1)" in journal
    assert ": built so (decision note 2; adds to D1)" in journal
    for path in (first, second):
        path.write_text(path.read_text().replace("summary = '''\n", "summary = '''\nwhat.\n"))
    loaded = load(tmp_path)
    assert [(n.id, n.relation) for n in loaded.decision_notes] == [
        ("DN1", "corrects D1"),
        ("DN2", "adds to D1"),
    ]
    current = " ".join(module.design_blocks(loaded, "runs")["current"].split())
    assert "*Corrected by DN1:* the branch deleted. *Added to by DN2:* built so." in current
    assert "| DN2 | " in module.render_decisions(loaded)
    assert module.note_problems(loaded, tmp_path) == []
    with pytest.raises(module.RecordError, match="on a decision that exists"):
        module.new_decision_note(paths, "D9", "adds", "x")
    with pytest.raises(module.RecordError, match="corrects or adds"):
        module.new_decision_note(paths, "D1", "replaces", "x")


def dn(number: int, on: str = "D1", kind: str = "corrects", history: str = "") -> str:
    """A decision note's file."""
    return (
        f'title = "note {number}"\ndate = 2026-11-09\nby = "user"\non = "{on}"\n'
        f'kind = "{kind}"\nsummary = "what"\n'
        f'history = "{history or f"JOURNAL.md#DN{number}"}"\n'
    )


def test_a_decision_note_and_its_journal_entry_must_agree(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    (tmp_path / "decisions" / "DN1.toml").write_text(dn(1, kind="adds"))
    (tmp_path / "decisions" / "DN2.toml").write_text(dn(2, history="JOURNAL.md#DN9"))
    (tmp_path / "JOURNAL.md").write_text(
        JOURNAL + '\n### <a id="DN1"></a>2026-11-09: note 1 (decision note 1; corrects D1)\n'
        '\n### <a id="DN3"></a>2026-11-09: stray (decision note 3; corrects D1)\n'
    )
    assert module.note_problems(load(tmp_path), tmp_path) == [
        "DN1: its JOURNAL.md heading says corrects D1, its file adds to D1",
        "DN2: `history` is JOURNAL.md#DN2",
        'DN2: JOURNAL.md has no entry headed <a id="DN2"></a>',
        "JOURNAL.md: DN3 has no file (decisions/DN3.toml)",
    ]


@pytest.mark.parametrize(
    ("files", "message"),
    [
        ({"DN2.toml": dn(2)}, "no file for DN1"),
        ({"DN1.toml": dn(1, on="D7")}, "DN1: on D7, unknown"),
        ({"DN1.toml": dn(1, kind="replaces")}, "`kind` is one of corrects, adds"),
        ({"DN1.toml": dn(1, on="B5")}, "`on` is a decision"),
    ],
)
def test_a_wrong_decision_note_is_refused(
    tmp_path: Path, files: dict[str, str], message: str
) -> None:
    module = project(tmp_path, {1: decision()})
    for name, text in files.items():
        (tmp_path / "decisions" / name).write_text(text)
    with pytest.raises(module.RecordError, match=message):
        load(tmp_path)


def test_the_users_note_gets_its_file_its_heading_and_notes_md(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    (tmp_path / "JOURNAL.md").write_text(JOURNAL)
    paths = module.Paths(tmp_path)
    path = module.new_note(paths, "a thought of mine")
    assert path == tmp_path / "notes" / "N1.toml"
    assert ": a thought of mine (note 1)" in (tmp_path / "JOURNAL.md").read_text()
    path.write_text(path.read_text().replace("summary = '''\n", "summary = '''\nit.\n"))
    loaded = load(tmp_path)
    assert module.note_problems(loaded, tmp_path) == []
    notes = module.views(loaded, paths)[tmp_path / "NOTES.md"]
    assert "| N1 | " in notes
    assert "a thought of mine" in notes
    assert "**The user's notes:** 1; latest: N1" in module.status_block(loaded, tmp_path)
    (tmp_path / "notes" / "N3.toml").write_text(path.read_text())
    with pytest.raises(module.RecordError, match="no file for N2"):
        load(tmp_path)


def test_a_note_may_carry_its_details_and_no_other_field(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    (tmp_path / "JOURNAL.md").write_text(JOURNAL)
    path = module.new_note(module.Paths(tmp_path), "a table of mine")
    text = path.read_text().replace("summary = '''\n", "summary = '''\nit.\n")
    path.write_text(text + "details = '''\n| a | b |\n|---|---|\n| 1 | 2 |\n'''\n")
    (note,) = load(tmp_path).notes
    assert "| 1 | 2 |" in note.details
    path.write_text(text + "colour = 'red'\n")
    with pytest.raises(module.RecordError, match="colour"):
        load(tmp_path)


def test_a_note_takes_only_a_title(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    (tmp_path / "JOURNAL.md").write_text(JOURNAL)
    paths = module.Paths(tmp_path)
    assert not module.run(["records.py", "note", "a title", "D1"], paths)
    assert not module.run(["records.py", "decision-note", "D1", "adds", "--help"], paths)
    assert not (tmp_path / "notes").exists()
    assert module.load_decision_notes(tmp_path / "decisions") == []


def test_a_deferred_question_waits_for_a_step_and_is_listed_apart(tmp_path: Path) -> None:
    module = project(
        tmp_path,
        {1: decision()},
        {
            1: question(),
            2: question(status="deferred", until='"S2"', title='"Later?"'),
            3: question(status="deferred", until='"someday"'),
        },
    )
    loaded = load(tmp_path)
    text = module.render_decisions(loaded)
    assert "## Deferred questions\n\n- Q2 (until S2, `runs`): Later?\n" in text
    assert "| Q2 |" not in text
    found = module.problems(loaded, tmp_path, [])
    assert any("Q3: `until` is a step, a milestone" in p for p in found), found
    assert "- Q2 (deferred until S2): Later?\n" in module.design_blocks(loaded, "runs")["questions"]
    (tmp_path / "questions" / "Q2.toml").write_text(question(status="deferred"))
    with pytest.raises(module.RecordError, match="`until` is given exactly"):
        load(tmp_path)


def test_a_section_is_one_line(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision(section="'''\ntwo\nlines\n'''")})
    with pytest.raises(module.RecordError, match="`section` is one line"):
        load(tmp_path)


def test_a_code_symbol_must_be_in_its_file(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    (tmp_path / "a.rs").write_text("fn chained_run() {}\n")
    assert module.code_problem("D1", "a.rs::chained_run", tmp_path) == ""
    assert module.code_problem("D1", "a.rs", tmp_path) == ""
    assert module.code_problem("D1", "a.rs::chained", tmp_path) == "D1: a.rs has no `chained`"
    assert module.code_problem("D1", "b.rs::x", tmp_path) == "D1: b.rs doesn't exist"


def test_anchors_are_placed_under_their_headings(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    (tmp_path / "archive").mkdir()
    (tmp_path / "archive" / "PROJECT.md").write_text(
        '# P\n\n<a id="D1"></a>\n## Runs <a id="D2"></a>\n\n#### Deep\n\n<a id="D3"></a>\n'
    )
    assert module.anchor_places(tmp_path) == {
        "D1": ("archive/PROJECT.md", ""),
        "D2": ("archive/PROJECT.md", "Runs"),
        "D3": ("archive/PROJECT.md", "Runs"),
    }


def test_status_md_gets_the_next_step_and_open_questions(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision(step='"S2"')}, {1: question()})
    status = tmp_path / "STATUS.md"
    status.write_text(f"# Status\n\n{module.begin('status')}{module.end('status')}\nBy hand.\n")
    text = module.views(load(tmp_path), module.Paths(tmp_path))[status]
    assert "- **Milestone:** M1, First.\n" in text
    assert "- **Next step:** S2, Planned one (decisions D1). Done when: another passes\n" in text
    assert "- **Then:** S3.\n" in text
    assert "- **Open questions:** 1 (`DECISIONS.md`).\n" in text
    assert text.endswith("By hand.\n")


def test_check_finds_missing_code_and_anchors(tmp_path: Path) -> None:
    module = project(
        tmp_path,
        {
            1: decision(code='["here.rs", "gone.rs"]', history='"archive/PROJECT.md#D1"'),
            # A dropped decision's code may be gone.
            2: decision(status="dropped", code='["gone.rs"]', history='"archive/PROJECT.md#D2"'),
            3: decision(history='"JOURNAL.md#D3"'),
            4: decision(history='"JOURNAL.md#D4"'),
        },
    )
    (tmp_path / "here.rs").write_text("")
    (tmp_path / "archive").mkdir()
    (tmp_path / "archive/PROJECT.md").write_text('- <a id="D2"></a>**Two:** text.\n')
    (tmp_path / "JOURNAL.md").write_text('### <a id="D3"></a>2026-11-08: three\n')
    module_problems = module.problems(load(tmp_path), tmp_path, [])
    assert "D1: gone.rs doesn't exist" in module_problems
    assert 'D1: archive/PROJECT.md has no anchor <a id="D1"></a>' in module_problems
    assert 'D4: JOURNAL.md has no anchor <a id="D4"></a>' in module_problems
    assert not any(p.startswith(("D2", "D3")) for p in module_problems)


def test_mentions_read_lists_and_ranges_but_not_years() -> None:
    found = records().mentions(
        "decision 12; decisions 326-328 and 330, decision 38A'; decision 2026 was a year"
    )
    assert found == {12, 326, 327, 328, 330, 38, 2026}


def test_a_mention_past_the_last_decision_is_reported(tmp_path: Path) -> None:
    text = tmp_path / "PLAN.md"
    text.write_text("built in decision 9 and decision 12; the year 2026 (decision 2026)\n")
    assert records().unknown_mentions([text], 10) == ["PLAN.md: decision 12 has no file"]


def test_new_records_take_the_next_number(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    created = module.new_decision(tmp_path / "decisions", "a new one")
    assert created.name == "D2.toml"
    assert (tmp_path / "decisions" / "next-id").read_text() == "D3\n"
    assert 'history = "JOURNAL.md#D2"' in created.read_text()
    asked = module.new_question(tmp_path / "questions", "why?")
    assert asked.name == "Q1.toml"
    assert (tmp_path / "questions" / "next-id").read_text() == "Q2\n"


def test_an_option_given_as_a_title_makes_no_record(tmp_path: Path) -> None:
    module = project(tmp_path, {1: decision()})
    assert module.main(["records.py", "decision", "--help"], module.Paths(tmp_path)) == 2
    assert not (tmp_path / "decisions" / "D2.toml").exists()
    assert module.main(["records.py", "question", "-h"], module.Paths(tmp_path)) == 2
    journal = tmp_path / "JOURNAL.md"
    journal.write_text("# Journal\n")
    assert module.main(["records.py", "note", "--help"], module.Paths(tmp_path)) == 2
    assert journal.read_text() == "# Journal\n"


def test_the_topics_are_read_from_the_design_readme(tmp_path: Path) -> None:
    readme = tmp_path / "README.md"
    readme.write_text(README)
    assert records().topics(readme) == {"runs", "chained-runs"}


def test_this_repositorys_records_are_current() -> None:
    module = records()
    paths = module.Paths(ROOT)
    loaded = module.load(paths)
    stale = [
        str(p.relative_to(ROOT))
        for p, text in module.views(loaded, paths).items()
        if p.read_text() != text
    ]
    assert stale == [], "out of date: run `make records`"


def test_a_step_may_be_a_milestone_or_a_bug(tmp_path: Path) -> None:
    project(
        tmp_path,
        {1: decision(step='"M1"'), 2: decision(step='"B5"'), 3: decision(step='"B6"')},
    )
    (tmp_path / "bugs").mkdir()
    (tmp_path / "bugs" / "B5.toml").write_text("")
    loaded = load(tmp_path)
    assert [loaded.state(d) for d in loaded.decisions] == [
        "planned (M1)",
        "planned (B5)",
        "built (B6 fixed)",
    ]


def test_a_step_named_like_a_milestone_is_refused(tmp_path: Path) -> None:
    # schedr's release 0.1.0 was once milestone R0.1 with a first step R0.1: ambiguous.
    module = project(tmp_path, {1: decision()}, plan=PLAN.replace('id = "S3"', 'id = "M1"'))
    with pytest.raises(module.RecordError, match="M1 names both a milestone and a step"):
        load(tmp_path)


def test_a_decisions_recorded_spec_change_is_two_lists_of_strings_or_none() -> None:
    """agy's review of M5.4c2: `changes` and `diff` were taken with any type."""
    rec = records()
    rec.spec_change("D1.toml", {})
    rec.spec_change("D1.toml", {"changes": ["a/b"], "diff": ["-x", "+y"]})
    for data in (
        {"changes": ["a/b"]},
        {"changes": "a/b", "diff": []},
        {"changes": [], "diff": "x"},
    ):
        with pytest.raises(rec.RecordError):
            rec.spec_change("D1.toml", data)


def test_the_spec_is_documentation_not_code_for_the_names_check() -> None:
    """agy's review of M5.4c2: words in spec/ counted as code names, hiding invented ones."""
    assert "spec/" in records().DOCUMENTS


def test_a_broken_spec_stops_render_and_check_with_its_reason(tmp_path: Path) -> None:
    """agy's second review of M5.4c2: `make records` fell back to the decisions silently."""
    rec = records()
    paths = rec.Paths(ROOT)
    loaded = rec.load(paths)
    spec_dir = ROOT / "spec"
    assert spec_dir.is_dir(), "this repository keeps a spec (decision 544)"
    tool = rec.spec_module(ROOT)
    assert tool is not None
    broken = tmp_path / "spec"
    broken.mkdir()
    for f in spec_dir.iterdir():
        (broken / f.name).write_text(f.read_text())
    (broken / "runs.md").write_text((broken / "runs.md").read_text() + "a stray line\n")
    copy = rec.Paths(tmp_path)
    for name in ("design", "scripts", "decisions", "plan"):
        (tmp_path / name).symlink_to(ROOT / name)
    with pytest.raises(rec.RecordError, match="the spec"):
        rec.views(loaded, copy)
    assert any("a spec file holds" in p for p in rec.spec_problems(loaded, copy, tool))


def test_affected_takes_no_option_for_its_revision() -> None:
    """agy's second review of M5.4c2: `--output=...` reached git diff as an option."""
    with pytest.raises(records().RecordError, match="isn't a commit or range"):
        records().changed_files(ROOT, "--output=/tmp/x")


def test_affected_refuses_a_path_or_an_unknown_revision() -> None:
    """agy's third review of M5.4c2: a path was read as a pathspec, an unknown one a traceback."""
    for since in ("not-a-commit", "scripts/records.py"):
        with pytest.raises(records().RecordError, match="isn't a commit or range"):
            records().changed_files(ROOT, since)


def test_a_spec_that_isnt_a_folder_is_reported_not_ignored(tmp_path: Path) -> None:
    """agy's fourth review of M5.4c2: a file named `spec` had to count as a spec, untested."""
    rec = records()
    for name in ("scripts", "design", "decisions", "plan"):
        (tmp_path / name).symlink_to(ROOT / name)
    (tmp_path / "spec").write_text("not a folder")
    assert rec.spec_module(tmp_path) is not None
    found = rec.spec_problems(rec.load(rec.Paths(ROOT)), rec.Paths(tmp_path))
    assert any("isn't a folder" in p for p in found)


def test_the_charts_helper_templates_are_code_for_the_names_check() -> None:
    """Decision 545's records: a name only in a chart's `_*.tpl` (`targetRefs`) was reported
    missing, as `.tpl` files weren't read."""
    rec = records()
    assert ".tpl" in rec.SUFFIXES
    assert ROOT / "charts" / "schedr" / "templates" / "_istio.tpl" in rec.tracked(ROOT)
