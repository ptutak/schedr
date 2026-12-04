"""The passing CI run of a push of a commit: waited for while it runs (B317)."""

from __future__ import annotations

import importlib.util
import json
import sys
from functools import lru_cache
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[3]
REPO = "ptutak/schedr"


@lru_cache(maxsize=1)
def ci_run() -> ModuleType:
    """Load scripts/ci_run.py."""
    path = ROOT / "scripts" / "ci_run.py"
    spec = importlib.util.spec_from_file_location("ci_run", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def answer(*runs: tuple[int, str, str, str | None]) -> object:
    """GitHub's answer listing `runs` (ID, repository, status, conclusion)."""
    return json.loads(
        json.dumps(
            {
                "total_count": len(runs),
                "workflow_runs": [
                    {
                        "id": run_id,
                        "head_repository": {"full_name": repository},
                        "status": status,
                        "conclusion": conclusion,
                    }
                    for run_id, repository, status, conclusion in runs
                ],
            }
        )
    )


class Clock:
    """A clock moved only by its sleeps."""

    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


def test_its_own_check_passes() -> None:
    ci_run().check()


def test_runs_are_read_from_githubs_answer() -> None:
    m = ci_run()
    runs = m.runs_of(answer((7, REPO, "completed", "success"), (8, REPO, "queued", None)))
    assert runs == [m.Run(7, REPO, "completed", "success"), m.Run(8, REPO, "queued", None)]


def test_an_answer_without_runs_is_an_error() -> None:
    with pytest.raises(ValueError, match="workflow_runs"):
        ci_run().runs_of({"message": "Not Found"})


def test_a_passing_run_is_found_at_once() -> None:
    m = ci_run()
    clock = Clock()
    found = m.find(
        REPO,
        "abc",
        get=lambda _repo, _sha: m.runs_of(answer((9, REPO, "completed", "success"))),
        clock=clock.time,
        sleep=clock.sleep,
    )
    assert (found, clock.slept) == (9, [])


def test_a_run_still_running_is_waited_for_until_it_passes() -> None:
    m = ci_run()
    clock = Clock()
    answers = [
        answer((9, REPO, "in_progress", None)),
        answer((9, REPO, "in_progress", None)),
        answer((9, REPO, "completed", "success")),
    ]
    found = m.find(
        REPO,
        "abc",
        get=lambda _repo, _sha: m.runs_of(answers.pop(0)),
        clock=clock.time,
        sleep=clock.sleep,
    )
    assert (found, clock.slept) == (9, [m.POLL, m.POLL])


def test_a_run_that_failed_fails_at_once_naming_it() -> None:
    m = ci_run()
    clock = Clock()
    with pytest.raises(SystemExit, match=r"no passing CI run of a push of abc \(9 failure\)"):
        m.find(
            REPO,
            "abc",
            get=lambda _repo, _sha: m.runs_of(answer((9, REPO, "completed", "failure"))),
            clock=clock.time,
            sleep=clock.sleep,
        )
    assert clock.slept == []


def test_no_run_at_all_fails_at_once() -> None:
    m = ci_run()
    with pytest.raises(SystemExit, match="none at all"):
        m.find(REPO, "abc", get=lambda _repo, _sha: [], clock=Clock().time, sleep=Clock().sleep)


def test_a_forks_passing_run_is_not_taken() -> None:
    m = ci_run()
    with pytest.raises(SystemExit, match="none at all"):
        m.find(
            REPO,
            "abc",
            get=lambda _repo, _sha: m.runs_of(answer((9, "x/schedr", "completed", "success"))),
            clock=Clock().time,
            sleep=Clock().sleep,
        )


def test_a_run_running_past_the_wait_fails_saying_so() -> None:
    m = ci_run()
    clock = Clock()
    with pytest.raises(SystemExit, match="still runs after 3 minutes"):
        m.find(
            REPO,
            "abc",
            get=lambda _repo, _sha: m.runs_of(answer((9, REPO, "queued", None))),
            clock=clock.time,
            sleep=clock.sleep,
            wait=180,
        )
    assert clock.slept == [m.POLL] * 3


def test_the_command_line_needs_the_repository(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("GITHUB_REPOSITORY", raising=False)
    with pytest.raises(SystemExit, match="GITHUB_REPOSITORY"):
        ci_run().main(["abc"])
