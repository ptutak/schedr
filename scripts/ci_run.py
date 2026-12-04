#!/usr/bin/env python3
"""The passing CI run of a push of a commit, whose wheel and docs a workflow builds on.

    python3 scripts/ci_run.py <sha>     prints the run's ID; waits while one is still running
    python3 scripts/ci_run.py check     its own check

A push's run of this repository only (`GITHUB_REPOSITORY`): a pull request's builds another tree
(agy's review of M5.3f). One still queued or running is waited for, up to `WAIT` (B317: a nightly
started while its commit's CI still ran failed with nothing tested); one finished without
passing, or none at all, fails at once. `gh` reads its token from `GH_TOKEN`.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import cast

WAIT = 75 * 60  # past CI's longest push run (57 minutes); the jobs' limits allow for it
POLL = 60
# What GitHub calls a run not finished yet.
UNFINISHED = frozenset({"queued", "in_progress", "waiting", "requested", "pending"})


@dataclass(frozen=True)
class Run:
    """A CI run, as much of it as the choice needs."""

    id: int
    repository: str
    status: str
    conclusion: str | None


def fields(value: object) -> dict[str, object] | None:
    """`value` as a JSON object, if it is one."""
    if not isinstance(value, dict):
        return None
    # A JSON object's keys are strings.
    return cast("dict[str, object]", value)


def runs_of(answer: object) -> list[Run]:
    """The runs in GitHub's answer to `actions/workflows/ci.yml/runs`."""
    top = fields(answer)
    if top is None:
        raise ValueError(f"GitHub's answer is not an object: {answer!r:.200}")
    found = top.get("workflow_runs")
    if not isinstance(found, list):
        raise ValueError("GitHub's answer has no `workflow_runs` list")
    runs: list[Run] = []
    for value in cast("list[object]", found):
        item = fields(value)
        if item is None:
            continue
        repository = fields(item.get("head_repository"))
        name = repository.get("full_name") if repository is not None else None
        run_id, status, conclusion = item.get("id"), item.get("status"), item.get("conclusion")
        if isinstance(run_id, int) and isinstance(name, str) and isinstance(status, str):
            runs.append(
                Run(run_id, name, status, conclusion if isinstance(conclusion, str) else None)
            )
    return runs


def choose(runs: Sequence[Run], repository: str) -> int | str | None:
    """A passing run's ID; else `"running"` while one is unfinished; else None (none will pass)."""
    own = [r for r in runs if r.repository == repository]
    for run in own:
        if run.status == "completed" and run.conclusion == "success":
            return run.id
    if any(r.status in UNFINISHED for r in own):
        return "running"
    return None


def fetch(repository: str, sha: str) -> list[Run]:
    """The CI runs of pushes of `sha`, newest first, as GitHub has them now."""
    answer = subprocess.run(
        [
            "gh",
            "api",
            f"repos/{repository}/actions/workflows/ci.yml/runs?head_sha={sha}&event=push&per_page=20",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    # JSON of any shape: `runs_of` checks it.
    return runs_of(cast("object", json.loads(answer)))


def find(
    repository: str,
    sha: str,
    get: Callable[[str, str], list[Run]] = fetch,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    wait: float = WAIT,
) -> int:
    """The passing CI run of `sha`, waiting while one runs; `SystemExit` when none will pass."""
    deadline = clock() + wait
    while True:
        runs = get(repository, sha)
        chosen = choose(runs, repository)
        if isinstance(chosen, int):
            return chosen
        if chosen is None:
            ended = ", ".join(f"{r.id} {r.conclusion}" for r in runs if r.repository == repository)
            raise SystemExit(
                f"no passing CI run of a push of {sha} ({ended or 'none at all'}): push it, or "
                + "rerun its CI, then run this again"
            )
        if clock() >= deadline:
            raise SystemExit(
                f"the CI run of a push of {sha} still runs after {wait / 60:.0f} minutes: "
                + "run this again once it has passed"
            )
        print(f"the CI run of {sha} still runs: waiting", file=sys.stderr, flush=True)
        sleep(POLL)


def check() -> None:
    """Its own check: the choice on runs of every kind."""
    repo = "o/r"
    passed = Run(1, repo, "completed", "success")
    failed = Run(2, repo, "completed", "failure")
    running = Run(3, repo, "in_progress", None)
    forked = Run(4, "x/r", "completed", "success")
    assert choose([failed, passed], repo) == 1
    assert choose([running, failed], repo) == "running"
    assert choose([failed], repo) is None
    assert choose([forked], repo) is None
    assert choose([], repo) is None


def main(argv: Sequence[str]) -> None:
    """The command line."""
    if list(argv) == ["check"]:
        check()
        print("ci_run: ok")
        return
    if len(argv) != 1:
        raise SystemExit(__doc__)
    repository = os.environ.get("GITHUB_REPOSITORY")
    if not repository:
        raise SystemExit("GITHUB_REPOSITORY is not set: the repository as owner/name")
    print(find(repository, argv[0]))


if __name__ == "__main__":
    main(sys.argv[1:])
