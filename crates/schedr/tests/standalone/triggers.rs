//! Triggers, sensors and events.

use pretty_assertions::assert_eq;

use super::*;

/// A folder of this name somewhere under `dir`.
pub(super) fn walk_for(dir: &Path, name: &str) -> Option<PathBuf> {
    for entry in std::fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if entry.file_name() == name {
                return Some(path);
            }
            if let Some(found) = walk_for(&path, name) {
                return Some(found);
            }
        }
    }
    None
}

/// M4.11b: a trigger runs while its DAG is unpaused, each new key starts one run with its event, a
/// repeat none, and it starts again from the last key acted on.
#[test]
fn a_trigger_starts_a_run_per_new_key_and_goes_on_from_its_bookmark() {
    const DAG: &str = r#"
import asyncio
from collections.abc import AsyncIterator

from schedr import Dag, Event, dag_ctx, task, trigger


@trigger
async def found(after: str | None, first: int) -> AsyncIterator[Event[int]]:
    if after is None:
        yield Event("a", first)
        yield Event("b", first + 1)
        yield Event("a", 99)
    else:
        yield Event(f"after-{after}", first + 2)
    await asyncio.sleep(3600)


@task
def seen(key: str, data: int) -> str:
    print(f"seen {key} {data}")
    return key


with Dag("ingest", trigger=found(first=10)):
    seen(dag_ctx.event.key, dag_ctx.event.data)
"#;
    let standalone = Standalone::start(&[("ingest.py", DAG)], None);
    standalone.wait("the DAG to be found", || {
        standalone.dag_ids().contains(&"ingest".to_owned())
    });
    assert_eq!(
        standalone.runs("ingest").len(),
        0,
        "paused, it isn't running"
    );
    let (code, _, err) = standalone.cli(&["dags", "unpause", "ingest"]);
    assert_eq!(code, 0, "{err}");
    let succeeded = |count: usize| {
        standalone.runs("ingest").len() == count
            && standalone
                .runs("ingest")
                .iter()
                .all(|run| run["state"] == "success")
    };
    standalone.wait("a run per new key", || succeeded(2));
    let hosts = || {
        let workers = standalone.cli_json(&["workers", "list"]);
        workers["workers"][0]["watcher_hosts"]
            .as_array()
            .map_or(0, Vec::len)
    };
    standalone.wait("it to take a watcher host", || hosts() == 1);
    let (code, _, err) = standalone.cli(&["dags", "pause", "ingest"]);
    assert_eq!(code, 0, "{err}");
    standalone.wait("it to stop", || hosts() == 0);
    let (code, _, err) = standalone.cli(&["dags", "unpause", "ingest"]);
    assert_eq!(code, 0, "{err}");
    standalone.wait("a run from its bookmark", || succeeded(3));
    let runs = standalone.runs("ingest");
    assert!(runs.iter().all(|run| run["kind"] == "event"), "{runs:?}");
    let logs = logs(standalone.dir.path());
    assert!(logs.contains("seen a 10"), "{logs}");
    assert!(logs.contains("seen b 11"), "{logs}");
    assert!(logs.contains("seen after-a 12"), "{logs}");
    assert!(
        !logs.contains("seen a 99"),
        "a repeat starts nothing: {logs}"
    );
}

/// M5.2h2: a trigger with more events ready than `in_flight` goes on as each is stored: every
/// one starts its run, in order, its bookmark the last.
#[test]
fn a_trigger_with_more_events_than_in_flight_gets_them_all_stored() {
    const DAG: &str = r#"
import asyncio
from collections.abc import AsyncIterator

from schedr import Dag, Event, dag_ctx, task, trigger


@trigger(in_flight=2)
async def backlog(after: str | None) -> AsyncIterator[Event[int]]:
    for n in range(8):
        yield Event(f"e{n}", n)
    await asyncio.sleep(3600)


@task
def seen(key: str) -> str:
    print(f"seen {key}")
    return key


with Dag("backlog", trigger=backlog()):
    seen(dag_ctx.event.key)
"#;
    let standalone = Standalone::start(&[("backlog.py", DAG)], None);
    standalone.wait("the DAG to be found", || {
        standalone.dag_ids().contains(&"backlog".to_owned())
    });
    let (code, _, err) = standalone.cli(&["dags", "unpause", "backlog"]);
    assert_eq!(code, 0, "{err}");
    standalone.wait("a run for each of the 8 events, done", || {
        let runs = standalone.runs("backlog");
        runs.len() == 8 && runs.iter().all(|run| run["state"] == "success")
    });
    let logs = logs(standalone.dir.path());
    for n in 0..8 {
        assert!(logs.contains(&format!("seen e{n}\n")), "e{n}: {logs}");
    }
}

/// M4.11b: a poke that raises keeps its bookmark and goes on, a generator that returned stays
/// stopped, and one that keeps blocking is switched off.
#[test]
fn a_poke_goes_on_after_raising_and_a_generator_that_returned_stays_stopped() {
    const DAGS: &str = r#"
import asyncio
import time
from collections.abc import AsyncIterator
from datetime import timedelta

from schedr import Dag, Event, dag_ctx, task, trigger


FAILED: set[str] = set()


@trigger.poke(every=timedelta(milliseconds=100))
async def polled_found(after: str | None) -> list[Event[int]]:
    count = 0 if after is None else int(after)
    if count == 2 and not FAILED:
        FAILED.add("yes")
        raise ValueError("no more for now")
    return [Event(str(count + 1), count)] if count < 3 else []


@trigger
async def once_found(after: str | None) -> AsyncIterator[Event[int]]:
    yield Event(f"after-{after}", 1)


@trigger
async def blocks(after: str | None) -> AsyncIterator[Event[int]]:
    time.sleep(600)
    yield Event("never", 1)


@task
def seen(key: str) -> str:
    return key


with Dag("polled", trigger=polled_found()):
    seen(dag_ctx.event.key)

with Dag("once", trigger=once_found()):
    seen(dag_ctx.event.key)

with Dag("blocking", trigger=blocks()):
    seen(dag_ctx.event.key)
"#;
    let config = "[watchers]\nblock_limit = \"1s\"\nswitch_off_after = 2\n";
    let standalone = Standalone::start_configured(
        &[("polled.py", DAGS)],
        None,
        &[],
        config,
        // Quick after a failure, so what doesn't start again does so for another reason.
        &[("SCHEDR_HIDDEN__MASTER__TRIGGER_RESTART_BACKOFF", "50ms")],
    );
    standalone.wait("the DAGs to be found", || standalone.dag_ids().len() == 3);
    // One host for the file: the one that blocks kills it for the others.
    for dag in ["polled", "once"] {
        let (code, _, err) = standalone.cli(&["dags", "unpause", dag]);
        assert_eq!(code, 0, "{err}");
    }
    standalone.wait("a run for each key, past the raise", || {
        standalone.runs("polled").len() == 3
    });
    standalone.wait("the generator's event", || {
        standalone.runs("once").len() == 1
    });
    std::thread::sleep(std::time::Duration::from_secs(2));
    assert_eq!(
        standalone.runs("once").len(),
        1,
        "started again it would say `after-after-None`"
    );
    let (code, _, err) = standalone.cli(&["dags", "unpause", "blocking"]);
    assert_eq!(code, 0, "{err}");
    standalone.wait("the blocking trigger to be switched off", || {
        standalone.cli_json(&["sensors", "switched-off"])["sensors"]
            .as_array()
            .is_some_and(|off| off.iter().any(|s| s["sensor"] == "blocks"))
    });
    std::thread::sleep(std::time::Duration::from_secs(2));
    assert_eq!(standalone.runs("blocking").len(), 0);
    let off = standalone.cli_json(&["sensors", "switched-off"]);
    assert_eq!(off["sensors"][0]["sensor"], "blocks", "it stays off: {off}");
}

/// M4.11b: a trigger reads the secrets it declares, and what it reads doesn't reach an event.
#[test]
fn a_trigger_reads_its_secrets_and_an_event_keeps_none() {
    const DAG: &str = r#"
import asyncio
from collections.abc import AsyncIterator

from schedr import Dag, Event, dag_ctx, task, task_ctx, trigger


@trigger(secrets=["etl/db#password"])
async def found(after: str | None) -> AsyncIterator[Event[str]]:
    yield Event("one", f"has {task_ctx.secret('etl/db', 'password')} in it")
    await asyncio.sleep(3600)


@task
def seen(data: str) -> str:
    print(f"seen data: {data}")
    return data


with Dag("guarded", trigger=found()):
    seen(dag_ctx.event.data)
"#;
    let standalone = Standalone::start(&[("guarded.py", DAG)], None);
    let (code, out, err) = standalone.secrets(None, &["set", "etl/db", "password=hunter22-pw"]);
    assert_eq!(code, 0, "{out}{err}");
    standalone.wait("the DAG to be found", || {
        standalone.dag_ids().contains(&"guarded".to_owned())
    });
    let (code, _, err) = standalone.cli(&["dags", "unpause", "guarded"]);
    assert_eq!(code, 0, "{err}");
    standalone.wait("its run", || {
        standalone
            .runs("guarded")
            .first()
            .is_some_and(|run| run["state"] == "success")
    });
    let logs = logs(standalone.dir.path());
    assert!(logs.contains("seen data: has **** in it"), "{logs}");
    assert!(!logs.contains("hunter22-pw"), "{logs}");
}

/// M4.11b: a trigger's status and events, from the CLI and the API; a manual run brings an event,
/// and writes none; a restart starts it from its bookmark; the DAG's page shows it.
#[test]
fn a_trigger_is_seen_restarted_and_run_again_by_hand() {
    const DAG: &str = r#"
import asyncio
from collections.abc import AsyncIterator

from schedr import Dag, Event, dag_ctx, task, trigger


@trigger
async def found(after: str | None) -> AsyncIterator[Event[int]]:
    yield Event("after-" + str(after), 1)
    await asyncio.sleep(3600)


@task
def seen(key: str, data: int) -> str:
    print(f"seen {key} {data}")
    return key


with Dag("ingest", trigger=found()):
    seen(dag_ctx.event.key, dag_ctx.event.data)
"#;
    let standalone = Standalone::start(&[("ingest.py", DAG)], None);
    standalone.wait("the DAG to be found", || {
        standalone.dag_ids().contains(&"ingest".to_owned())
    });
    let shown = standalone.cli_json(&["triggers", "show", "ingest"]);
    assert_eq!(shown["state"], "paused", "{shown}");
    let (code, _, err) = standalone.cli(&["runs", "trigger", "ingest"]);
    assert_ne!(code, 0);
    assert!(err.contains("needs an event"), "{err}");
    let (code, _, err) = standalone.cli(&["dags", "unpause", "ingest"]);
    assert_eq!(code, 0, "{err}");
    standalone.wait("its first event", || standalone.runs("ingest").len() == 1);
    let list = standalone.cli_json(&["triggers", "list"]);
    assert_eq!(list["triggers"][0]["trigger"], "found", "{list}");
    assert_eq!(list["triggers"][0]["state"], "running", "{list}");
    assert_eq!(list["triggers"][0]["bookmark"], "after-None", "{list}");
    let events = standalone.cli_json(&["triggers", "events", "ingest"]);
    assert_eq!(events["events"][0]["key"], "after-None", "{events}");
    assert_eq!(events["events"][0]["data"], 1, "{events}");

    // By hand: one stored, one given; neither is written as an event.
    let (code, out, err) = standalone.cli(&["runs", "trigger", "ingest", "--event", "after-None"]);
    assert_eq!(code, 0, "{out}{err}");
    let (code, out, err) = standalone.cli(&[
        "runs",
        "trigger",
        "ingest",
        "--event-key",
        "by-hand",
        "--event-data",
        "7",
    ]);
    assert_eq!(code, 0, "{out}{err}");
    let (code, _, err) = standalone.cli(&["runs", "trigger", "ingest", "--event", "nothing"]);
    assert_ne!(code, 0);
    assert!(err.contains("no event `nothing`"), "{err}");
    standalone.wait("the manual runs", || {
        let runs = standalone.runs("ingest");
        runs.len() == 3 && runs.iter().all(|run| run["state"] == "success")
    });
    let logs_now = logs(standalone.dir.path());
    assert!(logs_now.contains("seen by-hand 7"), "{logs_now}");
    assert_eq!(
        logs_now.matches("seen after-None 1").count(),
        2,
        "{logs_now}"
    );
    let events = standalone.cli_json(&["triggers", "events", "ingest"]);
    assert_eq!(events["events"].as_array().unwrap().len(), 1, "{events}");

    // Started again, from where it is.
    let (code, _, err) = standalone.cli(&["triggers", "restart", "ingest"]);
    assert_eq!(code, 0, "{err}");
    standalone.wait("a run from its bookmark", || {
        standalone.runs("ingest").len() == 4
    });
    let events = standalone.cli_json(&["triggers", "events", "ingest"]);
    assert_eq!(events["events"][0]["key"], "after-after-None", "{events}");

    let list = standalone.page("/").expect("the UI's DAG list");
    let href = list
        .split('"')
        .find(|part| part.ends_with("/dags/ingest"))
        .unwrap_or_else(|| panic!("no link to the DAG: {list}"))
        .to_owned();
    let page = standalone.page(&href).unwrap_or_default();
    assert!(page.contains("@trigger found"), "{page}");
    assert!(page.contains("after-after-None"), "{page}");
    assert!(page.contains("Run again"), "{page}");
    let (code, _, err) = standalone.cli(&["triggers", "restart", "nothing"]);
    assert_ne!(code, 0);
    assert!(err.contains("nothing"), "{err}");
}

/// `report` waits, with an `@sensor(wait_for=...)`, for the `load` of the `orders` run planned
/// for the same moment, and builds on its output (decision 353).
pub(super) const RUN_OF: &str = r#"
from datetime import timedelta
from schedr import Dag, RunOf, RunResult, sensor, task
from schedr.sensors import NotYet

@task
def load() -> int:
    return 3

@sensor(wait_for=RunOf("orders", task="load", lag=timedelta(0)), max_wait=timedelta(minutes=1))
async def loaded(run: RunResult[int], times: int) -> int | NotYet:
    print("given", run.dag_id, run.task_state, run.output)
    return (run.output or 0) * times

@task
def report(rows: int) -> None:
    print("rows", rows)

with Dag("orders"):
    load()

with Dag("report"):
    report(loaded(times=2).on(int))
"#;

pub(super) const TRIGGER_RUN_OF: &str = r#"
from datetime import timedelta
from schedr import Dag, Event, RunOf, RunResult, dag_ctx, task, trigger

@task
def load() -> int:
    return 7

@trigger(wait_for=RunOf("orders", task="load", lag=timedelta(hours=1)))
async def on_orders(run: RunResult[int], least: int) -> Event[int] | None:
    print("called for", run.dag_id, run.task_state, run.output)
    if run.output is None or run.output < least:
        return None
    return Event(data=run.output)

@task
def tally(orders: int) -> None:
    print("tally", orders)

with Dag("orders"):
    load()

with Dag("tally", trigger=on_orders(least=5)):
    tally(dag_ctx.event.data)
"#;

/// M4.11d2: an `@trigger(wait_for=...)` is called once for each run of the other DAG that ends
/// while it is live, given that run, and what it returns starts a run.
#[test]
fn a_trigger_waiting_for_another_dags_runs_is_called_for_each_and_starts_runs() {
    let standalone = Standalone::start(&[("trigger_run_of.py", TRIGGER_RUN_OF)], None);
    standalone.wait("DAGs `orders` and `tally`", || {
        standalone.dag_ids() == ["orders", "tally"]
    });
    let (code, _, err) = standalone.cli(&["dags", "unpause", "tally"]);
    assert_eq!(code, 0, "{err}");
    let mut orders = Vec::new();
    for moment in ["2026-10-15T00:00:00Z", "2026-10-16T00:00:00Z"] {
        let command = standalone.cli_json(&["runs", "trigger", "orders", "--for", moment]);
        let run = command["result"]["run_id"].as_str().unwrap().to_owned();
        standalone.wait_for_state(&run, "success");
        orders.push(run);
    }
    let succeeded = || {
        let runs = standalone.runs("tally");
        runs.len() == 2 && runs.iter().all(|run| run["state"] == "success")
    };
    standalone.wait("a run of tally for each of orders", succeeded);
    let mut planned: Vec<String> = standalone
        .runs("tally")
        .iter()
        .map(|run| run["planned_for"].as_str().unwrap().to_owned())
        .collect();
    planned.sort();
    assert_eq!(
        planned,
        ["2026-10-15T01:00:00Z", "2026-10-16T01:00:00Z"],
        "planned for the run's moment plus lag"
    );
    let shown = standalone.cli_json(&["triggers", "show", "tally"]);
    assert!(shown.get("called_for").is_none(), "both passed: {shown}");
    let logs = logs(standalone.dir.path());
    assert_eq!(
        logs.matches("called for orders success 7").count(),
        2,
        "{logs}"
    );
    assert_eq!(logs.matches("tally 7").count(), 2, "{logs}");
}

/// `ship` starts once per order paid, and waits in its run for that order to be packed
/// (decision 354): both events posted with `schedr events post`.
pub(super) const NAMED_EVENTS: &str = r#"
from schedr import Dag, EventNamed, ReceivedEvent, dag_ctx, task, wait_for
from schedr.types import Json

@task
def ship(order: str, packed: ReceivedEvent[Json]) -> None:
    print("shipped", order, packed.key, packed.data["box"])

with Dag("ship", trigger=EventNamed("paid")):
    ship(dag_ctx.event.key, wait_for(EventNamed("packed", key=dag_ctx.event.key)).on(ReceivedEvent))
"#;

/// M4.11e: an event posted starts a run of the DAG its name triggers, once per key; a step in
/// it waits for another event of its key, and its task reads that event.
#[test]
fn posted_events_start_runs_and_end_the_waits_for_them() {
    let standalone = Standalone::start(&[("ship.py", NAMED_EVENTS)], None);
    standalone.wait("DAG `ship`", || standalone.dag_ids() == ["ship"]);
    let (code, _, err) = standalone.cli(&["dags", "unpause", "ship"]);
    assert_eq!(code, 0, "{err}");
    let post = |name: &str, key: &str, data: &str| {
        let event = standalone.cli_json(&["events", "post", name, "--key", key, "--data", data]);
        assert_eq!(event["name"], name, "{event}");
    };
    post("paid", "o-1", r#"{"amount": 40}"#);
    post("paid", "o-1", r#"{"amount": 40}"#);
    standalone.wait("a run of ship", || standalone.runs("ship").len() == 1);
    // Another order's packing doesn't end the wait.
    post("packed", "o-2", r#"{"box": 2}"#);
    post("packed", "o-1", r#"{"box": 3}"#);
    let run = standalone.runs("ship")[0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    standalone.wait_for_state(&run, "success");
    assert_eq!(standalone.runs("ship").len(), 1, "one run per key");
    let logs = logs(standalone.dir.path());
    assert!(logs.contains("shipped o-1 o-1 3"), "{logs}");
    let listed = standalone.cli_json(&["events", "list", "--name", "paid"]);
    assert_eq!(
        listed["events"].as_array().map(Vec::len),
        Some(2),
        "{listed}"
    );
}

/// M4.11h: `pay` posts `paid` through `schedr.api` (twice with one idempotency key: one event)
/// and is refused a route not open to tasks; a command posts `packed` with `schedr task-ctx
/// events post`, a command's script with `schedr.api`; `audit`'s trigger, called for `paid`,
/// posts `audited` from its loop.
pub(super) const API_EVENTS: &str = r#"
import sys
from schedr import CommandOperator, Dag, Event, EventNamed, ReceivedEvent, api, task, task_ctx, trigger
from schedr.types import Json

SCHEDR = @SCHEDR@
SCRIPT = (
    "from schedr import api\n"
    "print('script posted', api.post_event('noted', key='o-1').posted_by)\n"
)

@task(secrets=["etl/db#password"])
def pay() -> None:
    # Masked as an output is: a secret it read isn't stored (Codex's review).
    api.post_event("leak", key="o-1", data={"echo": task_ctx.secret("etl/db", "password")})
    first = api.post_event("paid", key="o-1", data={"amount": 40}, idempotency_key="pay-o-1")
    again = api.post_event("paid", key="o-1", data={"amount": 40}, idempotency_key="pay-o-1")
    print("same event", first.id == again.id, first.posted_by)
    try:
        api.Client().request("GET", "/api/v1/dags")
    except api.ApiError as e:
        print("refused", e.status)

with Dag("order"):
    pay() >> CommandOperator("pack", ["sh", "-c",
        f"{SCHEDR} task-ctx events post packed --key o-1 --data '{{\"box\": 3}}'"]) >> CommandOperator(
        "note", [sys.executable, "-c", SCRIPT])

@trigger(wait_for=EventNamed("paid"))
async def on_paid(event: ReceivedEvent[Json]) -> Event | None:
    await api.apost_event("audited", key=event.key)
    return None

with Dag("audit", trigger=on_paid()):
    @task
    def nothing() -> None:
        pass
    nothing()
"#;

#[test]
fn tasks_commands_and_triggers_post_events_through_their_agent() {
    let dag = API_EVENTS.replace("@SCHEDR@", &format!("{BINARY:?}"));
    let standalone = Standalone::start(&[("ship.py", NAMED_EVENTS), ("order.py", &dag)], None);
    let (code, out, err) = standalone.secrets(None, &["set", "etl/db", "password=hunter22-pw"]);
    assert_eq!(code, 0, "{out}{err}");
    standalone.wait("DAGs", || {
        standalone.dag_ids() == ["audit", "order", "ship"]
    });
    for dag in ["ship", "audit"] {
        let (code, _, err) = standalone.cli(&["dags", "unpause", dag]);
        assert_eq!(code, 0, "{err}");
    }
    let command = standalone.cli_json(&["runs", "trigger", "order"]);
    let order = command["result"]["run_id"].as_str().unwrap().to_owned();
    standalone.wait_for_state(&order, "success");
    standalone.wait("a run of ship", || standalone.runs("ship").len() == 1);
    let ship = standalone.runs("ship")[0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    standalone.wait_for_state(&ship, "success");
    let logs = logs(standalone.dir.path());
    assert!(
        logs.contains(&format!("same event True task:order/{order}/pay")),
        "{logs}"
    );
    assert!(logs.contains("refused 403"), "{logs}");
    assert!(logs.contains("shipped o-1 o-1 3"), "{logs}");
    assert!(
        logs.contains(&format!("script posted task:order/{order}/note")),
        "{logs}"
    );
    let events = |name: &str| {
        let listed = standalone.cli_json(&["events", "list", "--name", name]);
        listed["events"].as_array().cloned().unwrap_or_default()
    };
    assert_eq!(events("paid").len(), 1, "one event for one idempotency key");
    assert_eq!(events("leak")[0]["data"]["echo"], "****");
    assert!(
        logs.contains("held a secret this task read"),
        "the task is told: {logs}"
    );
    assert_eq!(
        events("packed")[0]["posted_by"],
        format!("task:order/{order}/pack")
    );
    standalone.wait("the trigger's event", || events("audited").len() == 1);
    assert_eq!(events("audited")[0]["posted_by"], "trigger:audit");
}

/// `keyed` waits for an event whose key a mapped task made (Codex's review of M4.11e).
pub(super) const MAPPED_KEY: &str = r#"
from schedr import Dag, EventNamed, ReceivedEvent, task, wait_for
from schedr.types import Json

@task
def key_of(x: int) -> str:
    return f"order-{x}"

@task
def done(packed: ReceivedEvent[Json]) -> None:
    print("packed", packed.key)

with Dag("keyed"):
    keys = key_of.expand(x=[1])
    done(wait_for(EventNamed("packed", key=keys[0])).on(ReceivedEvent[Json]))
"#;

#[test]
fn a_wait_s_key_can_come_from_a_mapped_task() {
    let standalone = Standalone::start(&[("keyed.py", MAPPED_KEY)], None);
    standalone.wait("DAG `keyed`", || standalone.dag_ids() == ["keyed"]);
    let command = standalone.cli_json(&["runs", "trigger", "keyed"]);
    let run = command["result"]["run_id"].as_str().unwrap().to_owned();
    standalone.cli_json(&["events", "post", "packed", "--key", "order-1"]);
    standalone.wait_for_state(&run, "success");
    let logs = logs(standalone.dir.path());
    assert!(logs.contains("packed order-1"), "{logs}");
}

/// `bill` is started by an `@trigger(wait_for=EventNamed("paid"))` for each payment over 10,
/// and its `@sensor(wait_for=EventNamed("signed", key=...))` waits for that order's signature,
/// saying `NOT_YET` to one that isn't final (decision 354).
pub(super) const EVENT_FUNCTIONS: &str = r#"
from schedr import Dag, Event, EventNamed, ReceivedEvent, dag_ctx, sensor, task, trigger
from schedr.sensors import NOT_YET, NotYet
from schedr.types import Json

@trigger(wait_for=EventNamed("paid"))
async def on_paid(event: ReceivedEvent[Json], least: int) -> Event[int] | None:
    print("called for", event.key)
    amount = event.data["amount"]
    return Event(data=amount) if amount >= least else None

@task
def bill(order: str, amount: int, signer: str) -> None:
    print("billed", order, amount, signer)

with Dag("bill", trigger=on_paid(least=10)):
    @sensor(wait_for=EventNamed("signed", key=dag_ctx.event.key))
    async def signed(event: ReceivedEvent[Json]) -> str | NotYet:
        return event.data["by"] if event.data["final"] else NOT_YET

    bill(dag_ctx.event.key, dag_ctx.event.data, signed().on(str))
"#;

/// M4.11e part 2: an `@trigger(wait_for=EventNamed)` is called for each event posted, and an
/// `@sensor(wait_for=EventNamed)` is given the event of its key, then a later one.
#[test]
fn functions_waiting_for_events_are_called_with_them() {
    let standalone = Standalone::start(&[("bill.py", EVENT_FUNCTIONS)], None);
    standalone.wait("DAG `bill`", || standalone.dag_ids() == ["bill"]);
    let (code, _, err) = standalone.cli(&["dags", "unpause", "bill"]);
    assert_eq!(code, 0, "{err}");
    let post = |name: &str, key: &str, data: &str| {
        standalone.cli_json(&["events", "post", name, "--key", key, "--data", data]);
    };
    post("paid", "o-1", r#"{"amount": 4}"#);
    post("paid", "o-2", r#"{"amount": 40}"#);
    standalone.wait("a run of bill", || standalone.runs("bill").len() == 1);
    post("signed", "o-2", r#"{"by": "ann", "final": false}"#);
    post("signed", "o-2", r#"{"by": "bob", "final": true}"#);
    let run = standalone.runs("bill")[0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    standalone.wait_for_state(&run, "success");
    let logs = logs(standalone.dir.path());
    assert!(
        logs.contains("called for o-1") && logs.contains("called for o-2"),
        "{logs}"
    );
    assert!(logs.contains("billed o-2 40 bob"), "{logs}");
    assert_eq!(
        standalone.runs("bill").len(),
        1,
        "the small payment started none"
    );
}

#[test]
fn a_sensor_waiting_for_another_dags_run_is_given_it_and_builds_on_its_output() {
    let standalone = Standalone::start(&[("run_of.py", RUN_OF)], None);
    standalone.wait("DAGs `orders` and `report`", || {
        standalone.dag_ids() == ["orders", "report"]
    });
    let moment = "2026-10-15T00:00:00Z";
    let trigger = |dag: &str| {
        let command = standalone.cli_json(&["runs", "trigger", dag, "--for", moment]);
        command["result"]["run_id"].as_str().unwrap().to_owned()
    };
    let report = trigger("report");
    let orders = trigger("orders");
    standalone.wait_for_state(&orders, "success");
    standalone.wait_for_state(&report, "success");
    let logs = logs(standalone.dir.path());
    assert!(
        logs.contains("given orders success 3") && logs.contains("rows 6"),
        "{logs}"
    );
}

/// A run of one short wait step: its host is stopped once it has none left.
pub(super) const ONE_DELAY: &str = r#"
from datetime import timedelta
from schedr import Dag
from schedr.sensors import delay

with Dag("one_delay"):
    delay(timedelta(seconds=1))
"#;

/// B253: a wait step host the agent stops, its last wait step gone, ends without the warning
/// of a channel that ended (it said so once per host, every wait step on a quiet worker).
#[test]
fn a_host_stopped_after_its_last_wait_step_ends_without_a_warning() {
    let standalone = Standalone::start_configured(
        &[("one_delay.py", ONE_DELAY)],
        None,
        &[],
        "\n[log]\nlevel = \"info,schedr_agent::watchers=debug\"\n",
        &[],
    );
    standalone.wait("DAG `one_delay`", || standalone.dag_ids() == ["one_delay"]);
    let run_id = standalone.trigger("one_delay");
    standalone.wait_for_state(&run_id, "success");
    standalone.wait("the host's end", || {
        standalone
            .log()
            .contains("a watcher host with no wait step left ended")
    });
    let log = standalone.log();
    assert!(!log.contains("a watcher host's channel ended"), "{log}");
}

/// `load` is started by an `@trigger.poke(batch=...)`: what its pokes find within a window is one
/// run, its data the list of them (decision 352).
pub(super) const BATCHED: &str = r#"
from datetime import timedelta
from schedr import Dag, Event, dag_ctx, task, trigger

@trigger.poke(every=timedelta(milliseconds=200), batch=timedelta(seconds=2))
async def files(after: str | None) -> list[Event[str]]:
    number = 0 if after is None else int(after) + 1
    return [Event(str(number), f"file-{number}")] if number < 3 else []

@task
def load(found: list[Event[str]]) -> None:
    print("loaded", [event.data for event in found])

with Dag("load", trigger=files()):
    load(dag_ctx.event.data)
"#;

/// M4.11f: a poke's items gathered for `batch`, then one run with all of them.
#[test]
fn a_batched_poke_starts_one_run_per_window() {
    let standalone = Standalone::start(&[("load.py", BATCHED)], None);
    standalone.wait("DAG `load`", || standalone.dag_ids() == ["load"]);
    let (code, _, err) = standalone.cli(&["dags", "unpause", "load"]);
    assert_eq!(code, 0, "{err}");
    standalone.wait("a run of load", || standalone.runs("load").len() == 1);
    let run = standalone.runs("load")[0]["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    standalone.wait_for_state(&run, "success");
    let logs = logs(standalone.dir.path());
    assert!(
        logs.contains("loaded ['file-0', 'file-1', 'file-2']"),
        "{logs}"
    );
    assert_eq!(standalone.runs("load").len(), 1, "one window, one run");
}
