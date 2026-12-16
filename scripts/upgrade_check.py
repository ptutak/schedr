#!/usr/bin/env python3
"""The upgrade check: a database the previous release filled, migrated by this tree's binary.

From 1.0.0 on, a schema change is a new migration (decision 456), so a database a released
schedr made and used must migrate to the current schema and go on working (decision 498: run
before every release, in CI on every push). The check:

1. installs the newest release at or below the tree's version from PyPI (the one users upgrade
   from) into a throwaway environment, and takes that release's own documentation examples
   (`examples/docs` at its tag) as the DAGs;
2. has that release fill its database the way users do, every run succeeding: secrets set,
   runs of the cleanup, notification, secret and run-of examples, the poke, named-event and
   run-of triggers switched on, `paid` events posted, a backfill, a wait step whose host is
   killed for blocking (a strike), from 1.2.0 on an extension task of its dummy plugin
   (`examples/extensions` at its tag) reporting all it can, from 1.4.0 on a message a postman
   fetches, from 1.5.0 on a Parcel it carries back to a depot with its receipt; then **every table
   holds at least one row** (the coverage gate: a table a later release adds fails the check
   until something here fills it), but those `NOT_FILLED` names with the reason;
3. checks this tree's `schedr db status` finds the schema behind or up to date;
4. migrates it with this tree's `schedr db migrate` alone, and compares: **every old row is
   still there, its old columns' values the same** (but in the tables `NOT_KEPT` names, with
   the reason), and the schema is up to date;
5. starts this tree's `schedr standalone` (not migrating) on the same database and reads it
   back: the old runs, the event and the secrets still there, and a new run succeeds.

    python scripts/upgrade_check.py --binary target/debug/schedr [--database URL]
    ... --from 1.0.0   a given release, not the newest at or below the tree's version
    ... --keep         the work folder (the logs, the database) kept and named

Run it with the project's Python (`uv run`): it is the one this tree's tasks run with, and it
has `psycopg` for `--database`, an empty Postgres database (`make upgrade-check` and CI make
one). Without it the check runs on a SQLite file in its work folder. The tags must be fetched
(`git fetch --tags`): the old release's examples come from its tag.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import re
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYPI = "https://pypi.org/pypi/schedr/json"
FINAL = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")
STARTUP = 180.0
RUN_LIMIT = 180.0
FILL_LIMIT = 300.0

# The check's own DAGs, valid on every release from 1.0.0 on: one run to read back after the
# migration, and a wait step blocking its host's loop past `block_limit` (a strike).
OWN_DAGS = {
    "upgrade_check.py": '''"""The upgrade check's run (scripts/upgrade_check.py)."""

from schedr import CommandOperator, Dag, task

with Dag("upgrade_check"):

    @task
    def count() -> int:
        return 3

    CommandOperator("show", command=["echo", t"counted {count()}"])
''',
    "upgrade_notify.py": '''"""Notifications: one on the run's success, one a task sends itself."""

from schedr import Dag, Notify, api, task


@task
def done() -> str:
    api.notify("ops-slack", text="sent by a task")
    return "done"


with Dag("upgrade_notify", notify={"ops-slack": [Notify.RUN_SUCCEEDED]}):
    done()
''',
    "upgrade_strikes.py": '''"""A wait step whose host is killed for blocking its loop."""

import time
from datetime import timedelta

from schedr import NOT_YET, Dag, NotYet, sensor


@sensor.poke(every=timedelta(seconds=1), max_wait=timedelta(minutes=5))
async def blocks() -> str | NotYet:
    time.sleep(10)  # no await: the loop is blocked past `block_limit`, the host killed
    return NOT_YET


with Dag("upgrade_strikes"):
    blocks()
''',
    "upgrade_handed.py": '''"""A trigger whose call fails keeps the event it was handed."""

from schedr import Dag, Event, EventNamed, ReceivedEvent, task, trigger
from schedr.types import Json


@trigger(wait_for=EventNamed("paid"))
async def fails(event: ReceivedEvent[Json]) -> Event[Json] | None:
    raise RuntimeError("never done with it")


@task
def never() -> str:
    return "never"


with Dag("upgrade_handed", trigger=fails()):
    never()
''',
}
# From 1.4.0 on: messages between deployments (B327). The old release sends as `upgrade` and
# serves its mailbox port under a token; the check sends a message and plays a postman there,
# fetching the outbox (its lease; the message left unacked) and reporting.
MESSAGES_SINCE = (1, 4, 0)
MESSAGE_SENDER = "upgrade"
POSTMAN_TOKEN_HEADER = "x-schedr-postman-token"
POSTMAN_ID = "upgrade-post"
POSTMAN_COPY = "00000000-0000-4000-8000-0000000000a1"
# From 1.5.0 on: Parcels (decision 549). The check sends one, plays the postman carrying it
# back to the same deployment's `orders` depot, which its docs example `take_orders` reads from
# `acme-us/*` (so it is stamped as from there), and hands its sender a `delivered` receipt from
# the deployment it was sent to: `parcels_out`, `depot_parcels`, `parcel_copies` and
# `parcel_receipts` each get a row.
PARCELS_SINCE = (1, 5, 0)
PARCEL_TO = ("upgrade", "upgrade")
PARCEL_FROM = ("acme-us", "upgrade")
PARCEL_DEPOT = "orders"
# From 1.2.0 on: an extension task, its dummy plugin reporting a status, a link, a metric (its
# samples are sent once a minute) and a notification event.
EXTENSION_SINCE = (1, 2, 0)
EXTENSION_DAGS = {
    "upgrade_extension.py": '''"""An extension task reporting all a plugin can."""

from schedr import Dag, ExtensionTask

with Dag("upgrade_extension"):
    ExtensionTask(
        "job",
        name="dummy",
        version="1.0",
        payload=[
            {"status": ["working", 0.5]},
            {"link": ["Job", "https://jobs.example.com/1"]},
            {"metric": ["steps", 1, {"step": "upgrade"}]},
            {"notify": ["job_done", "the job ended", None]},
            {"return": {"rows": 3}},
        ],
    )
''',
}
# The examples' secrets, as `make standalone` sets them.
SECRETS = {
    "etl/db": "password=s3cret-db-password",
    "etl/api": "token=s3cret-api-token",
    "tenants/acme": "api_key=s3cret-acme-key",
}
# Runs triggered by hand: the check's own, then the old examples filling their tables.
TRIGGERED = ["upgrade_check", "upgrade_notify", "cleanup", "notifications_demo", "secrets_demo"]
TRIGGERED += ["orders"]
# Once `orders` has ended: they wait for its run (`wait_for` and an `@sensor` on `RunOf`).
AFTER_ORDERS = ["report", "checked_report"]
TRIGGERED_NO_WAIT = ["upgrade_strikes"]
# Switched on: a poke trigger (its events, its progress), the named-event and run-of ones.
# `inspect_packing`'s sensor says `NOT_YET` to a `packed` event without data: `sensor_passed`.
UNPAUSED = ["event_triggers", "inspect_payment", "ship_paid", "tally_orders", "inspect_packing"]
UNPAUSED += ["upgrade_handed"]
# Tables the old release can't fill from here, with the reason; none yet.
NOT_FILLED: dict[str, str] = {}
# Tables a migration may take rows from or change the old columns of, with the reason.
NOT_KEPT: dict[str, str] = {
    "master_lease": "`db migrate` holds the master's lease while it migrates: a new holder",
}
# Columns a migration may correct in rows it keeps, with the reason: the rest of each row is
# compared as any other (the user, 2026-12-03: name what is corrected, keep the rest strict).
CHANGED_COLUMNS: dict[str, dict[str, str]] = {
    "dag_triggers": {
        "event_name": "`db migrate` names what a trigger function waits for, from its stored "
        "version, where a release before B310's fix left it empty",
        "next_fire_at": "a trigger's stored next look, a cache: cleared when `db migrate` "
        "corrects its row, so the trigger loop looks again",
    },
    "task_instances": dict.fromkeys(
        ("handed_run", "handed_at", "waited_run", "waited_at"),
        "what a sensor was handed, its kind not stored: migration 0007 clears it, and a "
        "sensor waiting looks again (decision 559)",
    ),
    "trigger_progress": dict.fromkeys(
        ("run_of_handed_run", "run_of_handed_at"),
        "what a trigger was handed, its kind not stored: migration 0007 clears it, and "
        "its next call is handed an item again (decision 559)",
    ),
    "trigger_runs": {
        "handed_run": "what a trigger's call was handed, its kind not stored: migration 0007 "
        "clears it (decision 559)",
    },
}

# What waits were handed, stored without its kind before migration 0007 (decision 559), by the
# column its kind is stored in since: each column must hold something in what the old release
# filled, and nothing after the migration; each kind must be stored again by this tree's run.
HANDED = {
    ("task_instances", "handed_kind"): ("handed_run", "handed_at"),
    ("task_instances", "waited_kind"): ("waited_run", "waited_at"),
    ("trigger_progress", "run_of_handed_kind"): ("run_of_handed_run", "run_of_handed_at"),
    ("trigger_runs", "handed_kind"): ("handed_run",),
}
KEPT_ROWS = "trigger_progress"

# A table's column names and its rows, each value in a form that compares across reads.
type Table = tuple[list[str], list[tuple[object, ...]]]


def version_key(version: str) -> tuple[int, int, int] | None:
    """`(major, minor, patch)` of a final release (`1.0.0`); `None` for a pre-release."""
    found = FINAL.match(version)
    if found is None:
        return None
    major, minor, patch = (int(part) for part in found.groups())
    return major, minor, patch


def tree_version(cargo_toml: str) -> str:
    """The `[workspace.package]` version, an rc's `-rcN` dropped (`1.1.0-rc1` -> `1.1.0`)."""
    found = re.search(
        r'^\[workspace\.package\][^\[]*?^version = "([^"]+)"', cargo_toml, re.MULTILINE | re.DOTALL
    )
    if found is None:
        raise ValueError("Cargo.toml has no [workspace.package] version")
    return found.group(1).split("-", 1)[0]


def previous_release(released: Sequence[str], current: str) -> str:
    """The newest final release at or below `current`: the one users upgrade from.

    The tree's version moves only at a release, so on main between releases it is the last
    release's (its new migrations tested from it), and at a release commit the one before.
    """
    now = version_key(current)
    if now is None:
        raise ValueError(f"`{current}` is not a final version")
    older = [v for v in released if (key := version_key(v)) is not None and key <= now]
    if not older:
        raise ValueError(f"no release at or below {current} among {sorted(released)}")
    return max(older, key=lambda v: version_key(v) or (0, 0, 0))


def has_extensions(release: str) -> bool:
    """Whether `release` runs extensions (1.2.0 on)."""
    key = version_key(release)
    return key is not None and key >= EXTENSION_SINCE


def has_messages(release: str) -> bool:
    """Whether `release` sends messages between deployments (1.4.0 on)."""
    key = version_key(release)
    return key is not None and key >= MESSAGES_SINCE


def has_parcels(release: str) -> bool:
    """Whether `release` sends Parcels (1.5.0 on)."""
    key = version_key(release)
    return key is not None and key >= PARCELS_SINCE


def messages_env(release: str, port: int, token_file: Path) -> dict[str, str]:
    """The settings sending as a deployment, its mailbox port under a token (B327).

    `release` from 1.4.0 on serves `port` under the token in `token_file`; none before.
    """
    if not has_messages(release):
        return {}
    return {
        "SCHEDR_CONFIG__MESSAGES__SENDER": MESSAGE_SENDER,
        "SCHEDR_CONFIG__WEBSERVER__MAILBOX_PORT": str(port),
        "SCHEDR_CONFIG__WEBSERVER__MAILBOX_TOKEN_FILE": str(token_file),
    }


def mailbox_call(mailbox: str, token: str, method: str, path: str, body: object = None) -> object:
    """A postman's call to the mailbox at `mailbox`: `body` sent as JSON, the answer's JSON."""
    headers = {POSTMAN_TOKEN_HEADER: token, "content-type": "application/json"}
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(f"{mailbox}{path}", data=data, headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=30) as answer:
        if answer.status >= 300:  # noqa: PLR2004 - HTTP success
            raise RuntimeError(f"the mailbox's {method} {path}: {answer.status}")
        text = answer.read()
    return json.loads(text) if text else None


def as_postman(mailbox: str, token: str, version: str) -> None:
    """Plays a postman on the mailbox at `mailbox`: a fetch of the outbox, then a report.

    The fetch takes its lease and leaves what it gives unacked (B327: `outbox` stays filled,
    `postman_leases` and `postman_reports` get a row). From 1.5.0 on it carries the Parcels due
    too (`carried_parcels`).
    """
    query = f"postman={POSTMAN_ID}&copy={POSTMAN_COPY}&version={version}&federation=upgrade"
    mailbox_call(mailbox, token, "GET", f"/outbox?{query}")
    mailbox_call(mailbox, token, "POST", f"/outbox/report?{query}", {})
    if has_parcels(version):
        batch = mailbox_call(mailbox, token, "GET", f"/parcels/out?{query}")
        carried_parcels(mailbox, token, batch)


def carried_parcels(mailbox: str, token: str, batch: object) -> None:
    """Carries `batch`, a `GET /parcels/out`'s answer, back here, then each one's receipt.

    Each Parcel is delivered as from `PARCEL_FROM`, and its sender told it was delivered by
    `PARCEL_TO`, the deployment it was sent to. An answer other than `delivered` is an error.
    """
    items = batch.get("items") if isinstance(batch, dict) else None
    if not isinstance(items, list) or not items:
        raise RuntimeError(f"the outbox gave no Parcel to carry: {batch!r}")
    federation, sender = PARCEL_FROM
    delivery = [
        {
            **{k: v for k, v in item.items() if k not in ("to_federation", "to_sender")},
            "federation": federation,
            "sender": sender,
        }
        for item in items
        if isinstance(item, dict)
    ]
    answers = mailbox_call(mailbox, token, "POST", "/parcels/in", {"items": delivery})
    said = [a.get("said") for a in answers.get("answers", [])] if isinstance(answers, dict) else []
    if said != ["delivered"] * len(delivery):
        raise RuntimeError(f"the depot didn't store the Parcels carried: {answers!r}")
    at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    to_federation, to_sender = PARCEL_TO
    receipts = [
        {
            "parcel_id": item["id"],
            "said": "delivered",
            "federation": to_federation,
            "sender": to_sender,
            "postman": POSTMAN_ID,
            "at": at,
        }
        for item in delivery
    ]
    kept = mailbox_call(mailbox, token, "POST", "/parcels/receipts", {"receipts": receipts})
    if not isinstance(kept, dict) or kept.get("kept") != [True] * len(receipts):
        raise RuntimeError(f"the sender didn't keep the receipts: {kept!r}")


def own_dags(release: str) -> dict[str, str]:
    """The check's own DAG files `release` can read, by name."""
    return {**OWN_DAGS, **(EXTENSION_DAGS if has_extensions(release) else {})}


def triggered(release: str) -> list[str]:
    """The DAGs triggered by hand, all ending with success, that `release` has."""
    return [*TRIGGERED, *(["upgrade_extension"] if has_extensions(release) else [])]


def extension_env(release: str, examples: Path, python: Path) -> dict[str, str]:
    """The worker's settings for the dummy plugin of `release`'s examples, run with `python`."""
    if not has_extensions(release):
        return {}
    plugin = examples / "extensions" / "dummy" / "schedr-ext-dummy"
    return {
        "SCHEDR_CONFIG__EXTENSIONS__DUMMY__COMMAND": json.dumps([str(python), str(plugin)]),
        "SCHEDR_CONFIG__EXTENSIONS__DUMMY__VERSIONS": json.dumps(["1.0"]),
    }


def missing_tables(counts: dict[str, int], not_filled: dict[str, str]) -> list[str]:
    """The tables with no row, but those `not_filled` names (sqlx's own table left out)."""
    return sorted(
        name
        for name, rows in counts.items()
        if rows == 0 and name not in not_filled and not name.startswith("_sqlx")
    )


def lost_rows(
    before: dict[str, Table],
    after: dict[str, Table],
    not_kept: dict[str, str],
    changed: Mapping[str, Mapping[str, str]] | None = None,
) -> dict[str, str]:
    """What each table lost, but those `not_kept` names: itself, old columns, or old rows.

    Every row before must be there after with the same values in the old columns, but the
    columns `changed` names for its table (still there, their values not compared); rows added
    and new columns are fine (a migration's own bookkeeping, a column with its default).
    """
    lost: dict[str, str] = {}
    for name, (columns, rows) in sorted(before.items()):
        if name in not_kept:
            continue
        if name not in after:
            lost[name] = "the table is gone"
            continue
        new_columns, new_rows = after[name]
        if gone := [c for c in columns if c not in new_columns]:
            lost[name] = f"columns gone: {', '.join(gone)}"
            continue
        corrected = (changed or {}).get(name, {})
        kept = [i for i, c in enumerate(columns) if c not in corrected]
        at = [new_columns.index(columns[i]) for i in kept]
        left = Counter(tuple(row[i] for i in at) for row in new_rows)
        missing = 0
        for whole in rows:
            row = tuple(whole[i] for i in kept)
            if left[row] > 0:
                left[row] -= 1
            else:
                missing += 1
        if missing:
            lost[name] = f"{missing} of {len(rows)} rows gone or changed"
    return lost


def handed_empty(tables: Mapping[str, Table]) -> list[str]:
    """The columns of what waits were handed holding nothing, in a release before their kinds."""
    return [
        f"{table}.{column}"
        for (table, kind), columns in HANDED.items()
        if kind not in tables[table][0]
        for column in columns
        if not held(tables[table], column)
    ]


def handed_not_cleared(before: Mapping[str, Table], after: Mapping[str, Table]) -> list[str]:
    """The columns still holding what a wait was handed before its kind was stored."""
    return [
        f"{table}.{column}: {rows} rows"
        for (table, kind), columns in HANDED.items()
        if kind not in before[table][0]
        for column in columns
        if (rows := held(after[table], column))
    ]


def kinds_missing(before: Mapping[str, Table], now: Mapping[str, Table]) -> list[str]:
    """The kinds of what waits are handed that no row has stored since `before`.

    `trigger_progress` has one row a DAG, written over: any row of it with a kind will do, its
    call's own new row in `trigger_runs` showing it was handed something since.
    """
    return [
        f"{table}.{kind}"
        for table, kind in HANDED
        if held(now[table], kind) <= (0 if table == KEPT_ROWS else held(before[table], kind))
    ]


def keeps_item(tables: Mapping[str, Table]) -> bool:
    """Whether `upgrade_handed`'s trigger holds an item: its failed call never lets it go."""
    table = tables[KEPT_ROWS]
    items = column_of(table, "run_of_handed_run")
    return any(
        dag == "upgrade_handed" and item is not None
        for dag, item in zip(column_of(table, "dag_id"), items, strict=True)
    )


def held(table: Table, column: str) -> int:
    """How many rows hold a value in the column."""
    return sum(value is not None for value in column_of(table, column))


def column_of(table: Table, column: str) -> list[object]:
    """A column's values, one a row."""
    columns, rows = table
    at = columns.index(column)
    return [row[at] for row in rows]


def released_versions() -> list[str]:
    """The versions PyPI lists for schedr."""
    with urllib.request.urlopen(PYPI, timeout=30) as answer:
        data: dict[str, object] = json.load(answer)
    releases = data.get("releases")
    return sorted(releases) if isinstance(releases, dict) else []


def comparable(value: object) -> object:
    """`value` as it compares and hashes: JSON (Postgres's `jsonb`) as sorted text."""
    if isinstance(value, dict | list):
        return json.dumps(value, sort_keys=True, default=str)
    if isinstance(value, memoryview):
        return bytes(value)
    return value


def table_rows(url: str) -> dict[str, Table]:
    """Every table of the database at `url`: its columns and rows."""
    if url.startswith("sqlite:"):
        path = re.sub(r"^sqlite:(//)?", "", url).split("?", 1)[0]
        with contextlib.closing(sqlite3.connect(path)) as db:
            names = [
                r[0]
                for r in db.execute(
                    "SELECT name FROM sqlite_master "
                    "WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
                )
            ]
            tables: dict[str, Table] = {}
            for name in names:
                cursor = db.execute(f'SELECT * FROM "{name}"')
                columns = [d[0] for d in cursor.description]
                tables[name] = (columns, [tuple(map(comparable, r)) for r in cursor.fetchall()])
            return tables
    import psycopg  # noqa: PLC0415 - only for Postgres, from the project's environment

    with psycopg.connect(url) as db:
        names = [
            r[0]
            for r in db.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = current_schema()"
            ).fetchall()
        ]
        tables = {}
        for name in names:
            found = db.execute(f'SELECT * FROM "{name}"')
            columns = [d.name for d in found.description or []]
            tables[name] = (columns, [tuple(map(comparable, r)) for r in found.fetchall()])
        return tables


def table_counts(url: str) -> dict[str, int]:
    """Each table's row count in the database at `url`."""
    return {name: len(rows) for name, (_, rows) in table_rows(url).items()}


def free_port() -> int:
    """A loopback port nothing listens on now."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
    return port


def say(text: str) -> None:
    """One line of progress."""
    print(f"upgrade_check: {text}", flush=True)


def run(command: Sequence[str | Path], env: dict[str, str] | None = None) -> str:
    """`command`'s standard output; an error with both outputs if it fails."""
    done = subprocess.run(
        [str(part) for part in command], env=env, capture_output=True, text=True, check=False
    )
    if done.returncode != 0:
        raise RuntimeError(f"{' '.join(map(str, command))} failed:\n{done.stdout}{done.stderr}")
    return done.stdout


def answers(url: str) -> bool:
    """Whether `GET url` answers 200."""
    try:
        with urllib.request.urlopen(url, timeout=5) as answer:
            return bool(answer.status == 200)  # noqa: PLR2004 - HTTP OK
    except OSError:
        return False


def wait_for(ready: Callable[[], bool], limit: float, what: str, log: Path) -> None:
    """Polls `ready()` every second until it is true; an error naming `what` after `limit`."""
    deadline = time.monotonic() + limit
    while not ready():
        if time.monotonic() > deadline:
            raise RuntimeError(f"{what} not there after {limit:.0f} s; the log:\n{log.read_text()}")
        time.sleep(1)


@contextlib.contextmanager
def standalone(binary: Path, env: dict[str, str], log: Path, *, migrate: bool) -> Iterator[str]:
    """`binary standalone` until the block ends (SIGINT, as Ctrl-C); its API's URL.

    In a process group of its own: if it doesn't stop in a minute, the group is killed, its
    tasks too, before the work folder goes.
    """
    ports = {
        "SCHEDR_CONFIG__WEBSERVER__PORT": free_port(),
        "SCHEDR_CONFIG__MASTER__GRPC_PORT": free_port(),
        "SCHEDR_CONFIG__WORKER__LOG_PORT": free_port(),
        "SCHEDR_CONFIG__OPS__PORT": free_port(),
    }
    env = {**env, **{key: str(port) for key, port in ports.items()}}
    api = f"http://127.0.0.1:{ports['SCHEDR_CONFIG__WEBSERVER__PORT']}"
    with log.open("w") as out:
        process = subprocess.Popen(
            [str(binary), "standalone", *(["--migrate"] if migrate else []), "--no-ui"],
            env=env,
            stdout=out,
            stderr=out,
            start_new_session=True,
        )
        try:
            wait_for(lambda: answers(f"{api}/api/v1/dags"), STARTUP, f"{binary}'s API", log)
            yield api
        finally:
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()


class Cli:
    """A `schedr` CLI against one standalone's API."""

    def __init__(self, binary: Path, api: str, env: dict[str, str], log: Path) -> None:
        """`binary` against `api`, with `env`; `log` is the standalone's, shown on failure."""
        self.binary, self.api, self.env, self.log = binary, api, env, log

    def __call__(self, *args: str) -> str:
        """`schedr ARGS --server API`'s output."""
        return run([self.binary, *args, "--server", self.api], env=self.env)

    def json(self, *args: str) -> dict[str, object]:
        """The command's `--json` answer, an object."""
        found = json.loads(self(*args, "--json"))
        return found if isinstance(found, dict) else {}

    def runs(self, dag: str) -> list[dict[str, object]]:
        """The DAG's runs, as `runs list --json` gives them."""
        found = self.json("runs", "list", dag).get("runs", [])
        return [r for r in found if isinstance(r, dict)] if isinstance(found, list) else []

    def wait_for_dags(self, dags: Sequence[str]) -> None:
        """Waits until `dags list` shows every one of `dags` (parsed)."""

        def listed() -> bool:
            text = self("dags", "list", "--json")
            return all(f'"{dag}"' in text for dag in dags)

        wait_for(listed, STARTUP, f"the DAGs {', '.join(dags)}", self.log)

    def trigger(self, dag: str) -> str:
        """Triggers a manual run of `dag`; its ID."""
        result = self.json("runs", "trigger", dag).get("result")
        run_id = str(result.get("run_id", "")) if isinstance(result, dict) else ""
        if not run_id:
            raise RuntimeError(f"no run ID in the answer to triggering {dag}")
        return run_id

    def state(self, dag: str, run_id: str) -> str:
        """The run's state, empty if it isn't listed."""
        return next((str(r.get("state")) for r in self.runs(dag) if r.get("run_id") == run_id), "")

    def wait_for_end(self, dag: str, run_id: str) -> str:
        """Waits for the run to end; its final state."""
        ended = {"success", "failed", "cancelled"}
        wait_for(lambda: self.state(dag, run_id) in ended, RUN_LIMIT, f"{dag}'s end", self.log)
        return self.state(dag, run_id)


def old_examples(release: str, into: Path) -> Path:
    """The release's `examples` the check uses, from its tag, in `into`.

    `docs` and `standalone.toml`; `extensions` too, in a release that has them.
    """
    archive = subprocess.run(
        [
            "git",
            "-C",
            str(ROOT),
            "archive",
            f"v{release}",
            "examples/docs",
            "examples/standalone.toml",
            *(["examples/extensions"] if has_extensions(release) else []),
        ],
        capture_output=True,
        check=False,
    )
    if archive.returncode != 0:
        raise RuntimeError(
            f"no tag v{release} here (`git fetch --tags`): {archive.stderr.decode().strip()}"
        )
    with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as tar:
        tar.extractall(into, filter="data")
    return into / "examples"


def packing_runs(cli: Cli) -> set[str]:
    """`inspect_packing`'s runs so far."""
    return {str(r.get("run_id")) for r in cli.runs("inspect_packing")}


def post_packed(cli: Cli, key: str, seen: set[str]) -> None:
    """Posts `packed` for the `paid` event `key` while `inspect_packing`'s sensor waits for it.

    In its run for that event: one not among those `seen` before it was posted.

    It waits 3 s, from its start; posted without data, the sensor says `NOT_YET` to it.
    """
    wait_for(
        lambda: any(
            r.get("state") == "running" and str(r.get("run_id")) not in seen
            for r in cli.runs("inspect_packing")
        ),
        RUN_LIMIT,
        "inspect_packing's run",
        cli.log,
    )
    cli("events", "post", "packed", "--key", key)


def fill(
    cli: Cli,
    url: str,
    by_hand: Sequence[str],
    postman: Callable[[], None] | None = None,
    *,
    parcels: bool = False,
) -> list[str]:
    """The old release's part: every table filled; the IDs of the runs it ended with success.

    `by_hand` are the DAGs to trigger (`triggered`); `postman`, from 1.4.0 on, plays a postman
    on its mailbox once a message is sent (B327); with `parcels` (1.5.0 on) a Parcel is sent
    before it, for the postman to carry.
    """
    cli.wait_for_dags([*by_hand, *AFTER_ORDERS, *TRIGGERED_NO_WAIT, *UNPAUSED])
    for dag in UNPAUSED:
        cli("dags", "unpause", dag)
    started = {dag: cli.trigger(dag) for dag in [*by_hand, *TRIGGERED_NO_WAIT]}
    seen = packing_runs(cli)
    cli("events", "post", "paid", "--key", "order-1", "--data", '{"amount": 5}')
    if postman is not None:
        cli("messages", "send", "orders.shipped", "--key", "order-1")
        if parcels:
            to = "/".join(PARCEL_TO)
            cli("parcels", "send", "--to", to, "--depot", PARCEL_DEPOT, "--key", "order-1")
        postman()
    cli("runs", "backfill", "nightly", "--from", "2026-11-01T00:00", "--to", "2026-11-02T12:00")
    post_packed(cli, "order-1", seen)
    ended = {dag: cli.wait_for_end(dag, started[dag]) for dag in by_hand}
    started |= {dag: cli.trigger(dag) for dag in AFTER_ORDERS}
    ended |= {dag: cli.wait_for_end(dag, started[dag]) for dag in AFTER_ORDERS}
    say(f"the old release's runs: {', '.join(f'{d} {s}' for d, s in ended.items())}")
    if failed := {dag: state for dag, state in ended.items() if state != "success"}:
        raise RuntimeError(f"the old release's runs didn't succeed: {failed}")

    def empty() -> list[str]:
        if missing := missing_tables(table_counts(url), NOT_FILLED):
            return missing
        tables = table_rows(url)
        # Its own item, not one another trigger holds only while its call runs.
        kept = [] if keeps_item(tables) else ["what upgrade_handed's trigger was handed"]
        return handed_empty(tables) or kept

    try:
        wait_for(lambda: not empty(), FILL_LIMIT, "a row in every table", cli.log)
    except RuntimeError:
        raise RuntimeError(
            f"the old release left these empty: {', '.join(empty())}. Make it fill them here, "
            "or name a table in NOT_FILLED with the reason"
        ) from None
    return [started[dag] for dag in ended]


def check(binary: Path, python: Path, database: str | None, old: str, work: Path) -> None:
    """The whole check, in `work`; an error saying what failed."""
    say(f"from {old} (PyPI, its examples from v{old}) to this tree's {binary}")
    venv = work / "old"
    run(["uv", "venv", "--quiet", "--python", "3.14", venv])
    run(["uv", "pip", "install", "--quiet", "--python", venv / "bin" / "python", f"schedr=={old}"])
    examples = old_examples(old, work / "old-source")
    own = work / "upgrade"
    own.mkdir()
    for name, source in own_dags(old).items():
        (own / name).write_text(source)
    url = database or f"sqlite://{work / 'schedr.db'}?mode=rwc"
    base = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(work),
        "TZ": "UTC",
        "SCHEDR_CONFIG__DATABASE__URL": url,
        "SCHEDR_CONFIG_FILE": str(examples / "standalone.toml"),
        "SCHEDR_DAG_PATH": f"{examples / 'docs'}:{own}",
        "SCHEDR_CONFIG__WORKER__DATA_DIR": str(work / "data"),
        "SCHEDR_CONFIG__WATCHERS__BLOCK_LIMIT": "2s",
    }
    old_bin = venv / "bin" / "schedr"
    run([old_bin, "db", "migrate"], env=base)
    base["SCHEDR_SECRET_KEY"] = run([old_bin, "secrets", "new-key"], env=base).strip()
    for path, pair in SECRETS.items():
        run([old_bin, "secrets", "set", path, pair], env=base)
    old_python = venv / "bin" / "python"
    old_env = {
        **base,
        "SCHEDR_CONFIG__INTERPRETERS__PYTHON__PATH": str(old_python),
        **extension_env(old, examples, old_python),
    }
    by_hand = triggered(old)
    token_file = work / "postman-token"
    token = os.urandom(16).hex()
    token_file.write_text(token)
    token_file.chmod(0o600)
    mailbox_port = free_port()
    old_env |= messages_env(old, mailbox_port, token_file)
    postman = (
        (lambda: as_postman(f"http://127.0.0.1:{mailbox_port}", token, old))
        if has_messages(old)
        else None
    )
    with standalone(old_bin, old_env, work / "old.log", migrate=True) as api:
        succeeded = fill(
            Cli(old_bin, api, old_env, work / "old.log"),
            url,
            by_hand,
            postman,
            parcels=has_parcels(old),
        )
    before = table_rows(url)
    if nothing := handed_empty(before):
        raise RuntimeError(f"nothing for the migration to clear in: {', '.join(nothing)}")
    rows = sum(len(r) for _, r in before.values())
    say(f"{old} filled all {len(before)} tables ({rows} rows)")
    # Behind (migrations since the release) or up to date (none yet); anything else, such as
    # a schema this tree calls modified (B236), is an upgrade that can't work.
    status = run([binary, "db", "status"], env=base).strip()
    if not re.search(r": (up to date|outdated: \d+ migration\(s\) missing)", status):
        raise RuntimeError(f"this tree's `db status` on {old}'s database: {status}")
    say(f"this tree's db status: {status.split(': ', 1)[-1]}")
    # The migration alone, before this tree runs anything: then every old row must be there,
    # its old columns' values the same, and the schema up to date (the standalone below
    # doesn't migrate, so it can't make up for a migration left undone).
    run([binary, "db", "migrate", "--wait"], env=base)
    after = table_rows(url)
    if lost := lost_rows(before, after, NOT_KEPT, CHANGED_COLUMNS):
        raise RuntimeError(f"the migration lost data: {lost}")
    if wrong := handed_not_cleared(before, after):
        raise RuntimeError(f"what waits were handed isn't cleared: {'; '.join(wrong)}")
    status = run([binary, "db", "status"], env=base).strip()
    if not re.search(r": up to date", status):
        raise RuntimeError(f"this tree's `db status` after `db migrate`: {status}")
    say(f"migrated: every table kept its {rows} rows, their values the same")
    new_env = {**base, "SCHEDR_CONFIG__INTERPRETERS__PYTHON__PATH": str(python)}
    with standalone(binary, new_env, work / "new.log", migrate=False) as api:
        read_back(Cli(binary, api, new_env, work / "new.log"), url, after, (succeeded, by_hand))
    say("migrated and read back")


def read_back(
    cli: Cli,
    url: str,
    migrated: Mapping[str, Table],
    old_runs: tuple[list[str], Sequence[str]],
) -> None:
    """This tree's part: what the old release stored is still there and still works.

    `migrated` are the tables as the migration left them; `old_runs` the old release's runs that
    succeeded and the DAGs triggered by hand.
    """
    succeeded, by_hand = old_runs
    runs = {
        str(r.get("run_id")): str(r.get("state"))
        for d in [*by_hand, *AFTER_ORDERS]
        for r in cli.runs(d)
    }
    gone = [run_id for run_id in succeeded if runs.get(run_id) != "success"]
    if gone:
        raise RuntimeError(f"runs no longer shown as success after the migration: {gone}")
    if "order-1" not in cli("events", "list", "--name", "paid"):
        raise RuntimeError("the `paid` event posted before the migration is gone")
    if "s3cret-db-password" not in run([cli.binary, "secrets", "get", "etl/db"], env=cli.env):
        raise RuntimeError("the secret etl/db no longer reads back")
    run_id = cli.trigger("upgrade_check")
    if (state := cli.wait_for_end("upgrade_check", run_id)) != "success":
        raise RuntimeError(f"a new run on the migrated database ended {state}")
    # Sensors and trigger functions are handed items again, each kind stored (decision 559).
    for dag in ("orders", "checked_report"):
        if (state := cli.wait_for_end(dag, cli.trigger(dag))) != "success":
            raise RuntimeError(f"a new run of {dag} on the migrated database ended {state}")
    seen = packing_runs(cli)
    cli("events", "post", "paid", "--key", "order-after", "--data", '{"amount": 5}')
    post_packed(cli, "order-after", seen)

    def missing() -> list[str]:
        return kinds_missing(migrated, table_rows(url))

    try:
        wait_for(lambda: not missing(), RUN_LIMIT, "the kinds", cli.log)
    except RuntimeError:
        raise RuntimeError(
            f"nothing handed with its kind after the migration: {', '.join(missing())}"
        ) from None
    say(
        f"{len(succeeded)} old runs, the event and the secret read back; {run_id} ran, and "
        "sensors and triggers were handed items, their kinds stored"
    )


def remove(work: Path) -> None:
    """Deletes the work folder, schedr's read-only code copies in it too."""

    def writable_then_again(function: object, path: str, _error: BaseException) -> None:
        assert callable(function)
        Path(path).parent.chmod(stat.S_IRWXU)
        Path(path).chmod(stat.S_IRWXU)
        function(path)

    shutil.rmtree(work, onexc=writable_then_again)


def main(argv: list[str] | None = None) -> int:
    """Runs the check; 0 when it holds."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--binary", type=Path, required=True, help="this tree's schedr binary")
    parser.add_argument("--database", help="an empty Postgres database's URL (default: SQLite)")
    parser.add_argument("--from", dest="old", help="the release to upgrade from")
    parser.add_argument("--keep", action="store_true", help="keep the work folder and name it")
    args = parser.parse_args(argv)
    current = tree_version((ROOT / "Cargo.toml").read_text())
    old = args.old or previous_release(released_versions(), current)
    work = Path(tempfile.mkdtemp(prefix="schedr-upgrade-"))
    try:
        # This Python as it is: resolving a virtualenv's link would leave its packages behind.
        check(args.binary.resolve(), Path(sys.executable).absolute(), args.database, old, work)
    except RuntimeError as error:
        print(f"upgrade_check: FAILED: {error}", file=sys.stderr)
        return 1
    finally:
        if args.keep:
            say(f"the work folder: {work}")
        else:
            remove(work)
    return 0


if __name__ == "__main__":
    sys.exit(main())
