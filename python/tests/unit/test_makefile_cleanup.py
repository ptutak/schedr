"""The Makefile's cleanup on exit (B376): it runs every step and never changes a recipe's status.

A recipe run under `set -e` sets an EXIT trap that removes its containers. Under podman, `rm -f`
of a container that isn't there (never started, or gone by `--rm`) exits 125, as can `kill` with
no job; under `set -e` the trap then ends the shell at once with that code: the rest of the
cleanup never ran (a stress run's podman network stayed) and a passed run exited 125. Each trap is
taken from `make -n` with the container tool replaced by a fake that always fails, and run as the
recipe runs it.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]

# The recipes with an EXIT trap under `set -e`, and what their cleanup must have done.
# `-v`: a database's image keeps its files in a volume of its own, which `rm -f` alone leaves behind
# (some 3 GB after each `make test-integration`).
RECIPES = {
    "stress": ["rm -fv pg bouncer kafka rabbit", "network rm net"],
    "test-integration": ["rm -fv name vault mysql mariadb mongo sshd kafka rabbit"],
    "upgrade-check": ["rm -fv name"],
    "distributed": ["rm -fv vault"],
}


def trap_of(target: str, fake: Path) -> str:
    """The trap line of `target`'s recipe as make expands it, the container tool being `fake`."""
    if shutil.which("make") is None:
        pytest.skip("make isn't installed")
    shown = subprocess.run(
        ["make", "-n", target, f"CONTAINER={fake}"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    lines = [line.strip() for line in shown.splitlines() if line.strip().startswith("trap '")]
    assert len(lines) == 1, f"{target}: expected one trap in its recipe, found {lines}"
    return lines[0].removesuffix("\\").strip().removesuffix(";")


@pytest.mark.parametrize("target", sorted(RECIPES))
@pytest.mark.parametrize("status", [0, 3])
def test_a_failing_cleanup_step_neither_stops_the_rest_nor_changes_the_status(
    tmp_path: Path,
    target: str,
    status: int,
) -> None:
    calls = tmp_path / "calls"
    fake = tmp_path / "container"
    fake.write_text(f'#!/bin/sh\necho "$*" >> {calls}\nexit 125\n')
    fake.chmod(0o755)
    folder = tmp_path / "keys"
    folder.mkdir()
    (folder / "rabbitmq-password").write_text("x")
    names = " ".join(
        f"{name}={name}"
        for name in (
            "pg",
            "bouncer",
            "kafka",
            "rabbit",
            "net",
            "name",
            "vault",
            "mysql",
            "mariadb",
            "mongo",
            "sshd",
        )
    )
    script = (
        f"set -e; {names}; keys={folder}; buskeys={folder}; {trap_of(target, fake)}; exit {status}"
    )

    ran = subprocess.run(["sh", "-c", script], capture_output=True, text=True, check=False)

    assert ran.returncode == status, ran.stderr
    assert calls.read_text().splitlines() == RECIPES[target]
    if target in ("stress", "test-integration"):
        assert not folder.exists()
