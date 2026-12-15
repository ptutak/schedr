//! Sensors' and triggers' checks: what they wait for, events and their keys, trigger DAGs, runs
//! of other DAGs, batches.

use super::{
    BTreeMap, Dag, DagId, Expand, Reference, SensorMode, Task, TaskId, TaskKind, Value, WaitSource,
    kwargs_names, mapping, services_problems,
};

/// A `trigger=RunOf(...)` (decision 353) starts runs after another DAG's, never before them and
/// never after its own (a DAG starting itself would run for ever).
pub(super) fn run_of_trigger_problems(
    dag: &Dag,
    run_of: &schedr_model::task::RunOf,
    problems: &mut Vec<String>,
) {
    if run_of.dag == dag.id {
        problems.push(format!(
            "DAG `{}`: its trigger is a run of itself, which would start it for ever",
            dag.id
        ));
    }
    if let Some(why) = lag_problem(run_of) {
        problems.push(format!("DAG `{}`: {why}", dag.id));
    }
    if run_of.lag_ms.is_some_and(|lag| lag < 0) {
        problems.push(format!(
            "DAG `{}`: a RunOf trigger's `lag` can't be negative: a run can't be planned \
             before the one starting it",
            dag.id
        ));
    }
}

/// A `trigger=Chained(by=[...])` (decision 398) names at least one DAG, and not itself (a
/// DAG can't start a run of its own).
pub(super) fn chained_trigger_problems(dag: &Dag, by: &[DagId], problems: &mut Vec<String>) {
    if by.is_empty() {
        problems.push(format!(
            "DAG `{}`: `Chained(by=[])` names no DAG to start it; `Chained()` is any DAG",
            dag.id
        ));
    }
    if by.contains(&dag.id) {
        problems.push(format!(
            "DAG `{}`: `Chained(by=...)` names the DAG itself, which can't start its own runs",
            dag.id
        ));
    }
}

/// A `RunOf`'s lag over [`schedr_model::task::MAX_LAG_MS`] either way.
pub(super) fn lag_problem(run_of: &schedr_model::task::RunOf) -> Option<String> {
    run_of
        .lag_ms
        .filter(|lag| lag.unsigned_abs() > schedr_model::task::MAX_LAG_MS.unsigned_abs())
        .map(|lag| format!("RunOf's `lag` is at most 10 years either way, got {lag} ms"))
}

/// A trigger is a sensor with literal arguments, named unlike the DAG's tasks; only where one
/// starts the runs is there an event to read.
pub(super) fn event_problems(dag: &Dag, problems: &mut Vec<String>) {
    let schedr_model::Trigger::Event {
        task,
        restart_if_idle_ms,
        run_retries,
        ..
    } = &dag.trigger
    else {
        if let schedr_model::Trigger::RunOf { run_of } = &dag.trigger {
            run_of_trigger_problems(dag, run_of, problems);
            return;
        }
        if let schedr_model::Trigger::Chained { by: Some(by) } = &dag.trigger {
            chained_trigger_problems(dag, by, problems);
        }
        if let schedr_model::Trigger::EventNamed { event } = &dag.trigger {
            if event.key.is_some() {
                problems.push(format!(
                    "DAG `{}`: an EventNamed trigger takes no `key`: it starts a run per event \
                     of its name, each keyed by its own",
                    dag.id
                ));
            }
            return;
        }
        // Its runs each bring the Parcel that started them (decision 549).
        if matches!(dag.trigger, schedr_model::Trigger::Parcels { .. }) {
            return;
        }
        for task in &dag.tasks {
            let reads = task.references().into_iter().any(
                |reference| matches!(reference, Reference::DagCtx { field } if field.is_event()),
            );
            if reads {
                problems.push(format!(
                    "task `{}` uses dag_ctx.event, but no event trigger starts the DAG's runs",
                    task.id
                ));
            }
        }
        return;
    };
    let id = &task.id;
    if !matches!(task.kind, TaskKind::Sensor { .. }) {
        problems.push(format!("trigger `{id}`: its function must be a sensor's"));
    }
    if !task.references().is_empty() {
        problems.push(format!(
            "trigger `{id}`: its arguments must be literals, as no run exists yet"
        ));
    }
    problems.extend(services_problems(task));
    if dag.tasks.iter().any(|other| &other.id == id) {
        problems.push(format!("trigger `{id}` has the name of a task of the DAG"));
    }
    if *restart_if_idle_ms == Some(0) {
        problems.push(format!(
            "trigger `{id}`: restart_if_idle must be more than zero"
        ));
    }
    if let TaskKind::Sensor {
        mode,
        batch_ms: Some(batch),
        ..
    } = &task.kind
    {
        batch_problems(id, *mode, *batch, problems);
    }
    in_flight_problems(id, task, problems);
    trigger_wait_for_problems(
        dag,
        task,
        restart_if_idle_ms.is_some(),
        *run_retries,
        problems,
    );
    for declared in &task.secrets {
        if let Err(error) = declared.check() {
            problems.push(format!("trigger `{id}`: secrets=: {error}"));
        }
    }
    for name in &task.connections {
        if let Err(error) = TaskId::new(name) {
            problems.push(format!("trigger `{id}`: connections=: `{name}`: {error}"));
        }
    }
}

/// What an `@sensor(wait_for=RunOf(...))` (decision 353) can't be: a poke (it is called per
/// run, never on a timer; the user's, option A), given its run's parameter as an argument too, or
/// mapped.
pub(super) fn sensor_wait_for_problems(
    task: &Task,
    mode: SensorMode,
    arguments: &BTreeMap<String, Value>,
    wait_for: &schedr_model::task::SensorWaitFor,
    problems: &mut Vec<String>,
) {
    let id = &task.id;
    if mode == SensorMode::Poke {
        problems.push(format!(
            "task `{id}`: a @sensor.poke can't take `wait_for=`: it is called once per matching \
             run, never on a timer (a poke can read the run from the API itself)"
        ));
    }
    if arguments.contains_key(&wait_for.param) {
        problems.push(format!(
            "task `{id}`: `{}` is given the run it waits for, so it takes no argument",
            wait_for.param
        ));
    }
    match (&wait_for.parcels, wait_for.source()) {
        (Some(schedr_model::parcels::ReaderRef::Depot(_)), None) => {}
        (Some(schedr_model::parcels::ReaderRef::Replies(_)), None) => problems.push(format!(
            "task `{id}`: a sensor's `wait_for=` reads a depot; a Parcel's replies are read by \
             wait_for(sent.replies()) or a task's `parcels=`"
        )),

        (None, Some(WaitSource::RunOf(run_of))) => {
            if let Some(why) = lag_problem(run_of) {
                problems.push(format!("task `{id}`: {why}"));
            }
        }
        (None, Some(WaitSource::Event(event))) => {
            if let Some(why) = event.key.as_ref().and_then(event_key_problem) {
                problems.push(format!("task `{id}`: its event's key {why}"));
            }
        }
        // Two sources, or none.
        (Some(_), Some(_)) | (None, None) => problems.push(format!(
            "task `{id}`: `wait_for` is a RunOf, an EventNamed or a Parcels reader, one of them"
        )),
    }
    if wait_for.timeout_ms == Some(0) {
        problems.push(format!(
            "task `{id}`: a call's `timeout` must be above zero"
        ));
    }
    if mapping::is_mapped(task) {
        problems.push(format!(
            "task `{id}`: a @sensor with `wait_for=` can't be mapped"
        ));
    }
}

/// What a wait step (`@sensor`, `@sensor.poke`) can't be.
pub(super) fn sensor_problems(task: &Task, problems: &mut Vec<String>) {
    let TaskKind::Sensor {
        arguments,
        mode,
        every_ms,
        max_wait_ms,
        wait_for,
        ..
    } = &task.kind
    else {
        return;
    };
    let id = &task.id;
    if let Some(wait_for) = wait_for {
        sensor_wait_for_problems(task, *mode, arguments, wait_for, problems);
    }
    match (mode, every_ms) {
        (SensorMode::Poke, None | Some(0)) => {
            problems.push(format!(
                "task `{id}`: a @sensor.poke needs `every` above zero"
            ));
        }
        (SensorMode::Loop, Some(_)) => {
            problems.push(format!("task `{id}`: only a @sensor.poke has `every`"));
        }
        _ => {}
    }
    if *max_wait_ms == Some(0) {
        problems.push(format!(
            "task `{id}`: a wait step's `max_wait` must be above zero"
        ));
    }
}

/// A DAG's task with `batch` (decision 352): it is a trigger's, a wait step ending with one value.
pub(super) fn batch_in_a_step(task: &Task) -> Option<String> {
    matches!(
        task.kind,
        TaskKind::Sensor {
            batch_ms: Some(_),
            ..
        }
    )
    .then(|| {
        format!(
            "task `{}`: `batch` is for an @trigger.poke, which starts runs: a wait step ends \
             with one value",
            task.id
        )
    })
}

/// What an `@trigger(in_flight=...)` (M5.2h2) can't be: outside 1 to
/// [`schedr_model::task::MAX_IN_FLIGHT`], or on a trigger with `wait_for`, which tells one event a
/// call.
pub(super) fn in_flight_problems(id: &TaskId, task: &Task, problems: &mut Vec<String>) {
    let TaskKind::Sensor {
        in_flight: Some(in_flight),
        wait_for,
        ..
    } = &task.kind
    else {
        return;
    };
    if !(1..=schedr_model::task::MAX_IN_FLIGHT).contains(in_flight) {
        problems.push(format!(
            "trigger `{id}`: `in_flight` is 1 to {}, got {in_flight}",
            schedr_model::task::MAX_IN_FLIGHT
        ));
    }
    if wait_for.is_some() {
        problems.push(format!(
            "trigger `{id}`: `in_flight` is for a trigger without `wait_for`: that one tells \
             one event a call"
        ));
    }
}

/// What an `@trigger.poke(batch=...)` (decision 352) can't be: anything but a poke, or a window
/// of nothing. (A poke is never restarted as idle, so `restart_if_idle` can't cut a window.)
pub(super) fn batch_problems(
    id: &TaskId,
    mode: SensorMode,
    batch: u64,
    problems: &mut Vec<String>,
) {
    if mode != SensorMode::Poke {
        problems.push(format!(
            "trigger `{id}`: `batch` is for an @trigger.poke: an @trigger batches by yielding \
             one event holding the group"
        ));
    }
    if batch == 0 {
        problems.push(format!("trigger `{id}`: `batch` must be more than zero"));
    }
}

/// What an `@trigger(wait_for=RunOf(...))` (decision 353) can't be: anything but a function
/// called once per run (no timer, no idle restart), given its run as an argument too, or reading
/// its own DAG's runs; `run_retries` is for it alone.
pub(super) fn trigger_wait_for_problems(
    dag: &Dag,
    task: &Task,
    idle_restart: bool,
    run_retries: Option<u32>,
    problems: &mut Vec<String>,
) {
    let id = &task.id;
    let TaskKind::Sensor {
        mode,
        arguments,
        wait_for: Some(wait_for),
        ..
    } = &task.kind
    else {
        if run_retries.is_some() {
            problems.push(format!(
                "trigger `{id}`: `run_retries` is for a trigger with `wait_for=`"
            ));
        }
        return;
    };
    if *mode != SensorMode::Loop {
        problems.push(format!(
            "trigger `{id}`: with `wait_for=` it is called once per run, never on a timer"
        ));
    }
    if idle_restart {
        problems.push(format!(
            "trigger `{id}`: with `wait_for=` it is called once per run: nothing to restart \
             when idle"
        ));
    }
    if arguments.contains_key(&wait_for.param) {
        problems.push(format!(
            "trigger `{id}`: `{}` is given the run it waits for, so it takes no argument",
            wait_for.param
        ));
    }
    match wait_for.source() {
        Some(WaitSource::RunOf(run_of)) => {
            if run_of.dag == dag.id {
                problems.push(format!(
                    "trigger `{id}`: it waits for runs of its own DAG, which would start it for \
                     ever"
                ));
            }
            if let Some(why) = lag_problem(run_of) {
                problems.push(format!("trigger `{id}`: {why}"));
            }
            if run_of.lag_ms.is_some_and(|lag| lag < 0) {
                problems.push(format!(
                    "trigger `{id}`: its RunOf's `lag` can't be negative: a run can't be planned \
                     before the one starting it"
                ));
            }
        }
        Some(WaitSource::Event(event)) => {
            if event.key.is_some() {
                problems.push(format!(
                    "trigger `{id}`: an EventNamed it waits for takes no `key`: it is called for \
                     every event of its name"
                ));
            }
        }
        None => problems.push(format!(
            "trigger `{id}`: `wait_for` is a RunOf or an EventNamed, one of them"
        )),
    }
    if wait_for.timeout_ms == Some(0) {
        problems.push(format!(
            "trigger `{id}`: a call's `timeout` must be above zero"
        ));
    }
}

/// What a `wait_for` step (decision 353) can't be.
pub(super) fn wait_for_problems(
    task: &Task,
    run_of: &schedr_model::task::RunOf,
    max_wait_ms: Option<u64>,
    problems: &mut Vec<String>,
) {
    let id = &task.id;
    if let Some(why) = lag_problem(run_of) {
        problems.push(format!("task `{id}`: {why}"));
    }
    if max_wait_ms == Some(0) {
        problems.push(format!(
            "task `{id}`: wait_for's `max_wait` must be above zero"
        ));
    }
    if mapping::is_mapped(task) {
        problems.push(format!("task `{id}`: wait_for can't be mapped"));
    }
}

/// What a `TriggerDagOperator` (decisions 358-362) can't be (mapped, see
/// `trigger_dag_expand_problems`): waiting for no time, given `max_wait` without waiting, planned for a literal that
/// isn't a time, or given what the master can't work out (it starts the run, not a runner): a
/// text template or a secret.
pub(super) fn trigger_dag_problems(
    task: &Task,
    (max_wait_ms, wait): (Option<u64>, bool),
    params: &BTreeMap<String, Value>,
    planned_for: Option<&Value>,
    problems: &mut Vec<String>,
) {
    let id = &task.id;
    let named = params
        .iter()
        .map(|(key, value)| (format!("`params[{key:?}]`"), value))
        .chain(planned_for.map(|value| ("`planned_for`".to_owned(), value)));
    for (name, value) in named {
        if let Some(what) = not_for_the_master(value) {
            problems.push(format!(
                "task `{id}`: {name} can't be {what}: the master starts the run and reads no \
                 secret and renders no template; pass the value from an upstream task"
            ));
        }
    }
    if max_wait_ms == Some(0) {
        problems.push(format!("task `{id}`: `max_wait` must be above zero"));
    }
    if max_wait_ms.is_some() && !wait {
        problems.push(format!(
            "task `{id}`: `max_wait` is for `wait=True`; with `wait=False` it ends once the run \
             is created"
        ));
    }
    if let Some(Value::Literal(literal)) = planned_for
        && literal
            .get("$datetime")
            .and_then(serde_json::Value::as_str)
            .is_none_or(|text| text.parse::<jiff::Timestamp>().is_err())
    {
        problems.push(format!(
            "task `{id}`: `planned_for` is a datetime with an offset or a reference, not \
             {literal}"
        ));
    }
}

/// What in `value` the master can't work out, if anything: a text template or a secret.
pub(super) fn not_for_the_master(value: &Value) -> Option<&'static str> {
    match value {
        Value::Template(_) => Some("a text template"),
        Value::Ref(schedr_model::value::Reference::Secret(_)) => Some("a secret"),
        Value::List(items) => items.iter().find_map(not_for_the_master),
        Value::Map(entries) => entries.values().find_map(not_for_the_master),
        Value::Literal(_) | Value::Ref(_) => None,
    }
}

/// What a `wait_for(EventNamed(...))` (decision 354) can't be: mapped, waiting for no time, or
/// keyed by what isn't a string the master can work out for the run (a literal string, the
/// run's params, its ID, its DAG, its own event's key, an upstream output).
pub(super) fn wait_for_event_problems(
    task: &Task,
    event: &schedr_model::task::EventNamed,
    max_wait_ms: Option<u64>,
    problems: &mut Vec<String>,
) {
    let id = &task.id;
    if max_wait_ms == Some(0) {
        problems.push(format!(
            "task `{id}`: wait_for's `max_wait` must be above zero"
        ));
    }
    if mapping::is_mapped(task) {
        problems.push(format!("task `{id}`: wait_for can't be mapped"));
    }
    if let Some(key) = &event.key
        && let Some(why) = event_key_problem(key)
    {
        problems.push(format!("task `{id}`: EventNamed's `key` {why}"));
    }
}

/// Why `key` can't be an `EventNamed`'s key, if it can't: a literal string, or one reference the
/// master resolves for the run (decision 354).
pub(super) fn event_key_problem(key: &Value) -> Option<&'static str> {
    use schedr_model::value::{DagCtxField, Reference};
    match key {
        Value::Literal(serde_json::Value::String(text)) if text.is_empty() => {
            Some("can't be empty")
        }
        Value::Literal(serde_json::Value::String(_)) => None,
        Value::Literal(_) => Some("is a string"),
        Value::Ref(reference) => match reference {
            Reference::Param { .. }
            | Reference::Output { .. }
            | Reference::DagCtx {
                field: DagCtxField::RunId | DagCtxField::DagId | DagCtxField::EventKey,
            } => None,
            Reference::Secret(_) => Some("can't be a secret: it is stored and shown"),
            Reference::Outcome { .. } | Reference::DagCtx { .. } => Some(
                "is a literal string, the run's params, `dag_ctx.run.id`, `dag_ctx.dag_id`, \
                 `dag_ctx.event.key` or an upstream output",
            ),
        },
        _ => Some(
            "is a literal string, the run's params, `dag_ctx.run.id`, `dag_ctx.dag_id`, \
             `dag_ctx.event.key` or an upstream output",
        ),
    }
}

/// A mapped `TriggerDagOperator` (decision 407): it maps `params` or `planned_for`, each once,
/// neither also fixed (`fixed`: whether `params` and `planned_for` are), over what the master can
/// work out (no template, no secret).
pub(super) fn trigger_dag_expand_problems(
    task: &Task,
    expand: &Expand,
    (params_fixed, planned_fixed): (bool, bool),
    problems: &mut Vec<String>,
) {
    let id = &task.id;
    let (names, values, how): (Vec<&str>, Vec<&Value>, &str) = match expand {
        Expand::Product(over) => {
            if over.is_empty() {
                problems.push(format!("task `{id}`: `.expand()` names no argument"));
            }
            let mut seen = std::collections::BTreeSet::new();
            for name in over.iter().map(|m| m.name.as_str()) {
                if !seen.insert(name) {
                    problems.push(format!(
                        "task `{id}`: argument `{name}` is mapped twice (`.expand()`)"
                    ));
                }
            }
            (
                over.iter().map(|m| m.name.as_str()).collect(),
                over.iter().map(|m| &m.value).collect(),
                "`.expand()`",
            )
        }
        Expand::Kwargs(over) => {
            let mut names: Vec<&str> = kwargs_names(over).into_iter().flatten().collect();
            names.sort_unstable();
            names.dedup();
            (names, vec![over], "`.expand_kwargs()`")
        }
    };
    for name in names {
        let fixed = match name {
            "params" => params_fixed,
            "planned_for" => planned_fixed,
            _ => {
                problems.push(format!(
                    "task `{id}`: a TriggerDagOperator maps `params` or `planned_for`, not \
                     `{name}` ({how})"
                ));
                continue;
            }
        };
        if fixed {
            problems.push(format!(
                "task `{id}`: argument `{name}` is both fixed (`.partial()`) and mapped ({how})"
            ));
        }
    }
    for value in values {
        if let Some(what) = not_for_the_master(value) {
            problems.push(format!(
                "task `{id}`: what it maps over can't hold {what}: the master starts the runs \
                 and reads no secret and renders no template; pass the values from an upstream \
                 task"
            ));
        }
    }
}
