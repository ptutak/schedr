//! The master's checks of uploaded parse results.
//!
//! The Python API already refuses wrong DAGs at parse time; the master checks again what it
//! relies on to schedule (it never runs user code, so DAG JSON is its only view of a DAG): the
//! version that produced it, where it is, its trigger, task IDs, edges, cycles and the
//! references between tasks. A file with an invalid DAG is treated as a file that failed to
//! import: its DAGs keep their last good version (see archive/PROJECT.md, DAG code delivery).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path};

use schedr_model::runner::{ErrorSummary, ParsedFile};
use schedr_model::task::{CleanupRun, Task, WaitSource};
use schedr_model::{
    CommandLine, Dag, DagId, EdgeKind, Expand, Reference, ResourceRole, SchedrVersion, SecretDecl,
    SensorMode, TaskId, TaskKind, Template, TemplatePart, TypeDesc, Value,
};

use crate::fire_times::FireTimes;
use crate::mapping;

mod edges;
mod extensions;
mod parcels;
mod sensors;
#[cfg(test)]
mod tests;
use edges::{
    cycle, edge_problems, first_of_problems, group_problems, reference_problems, resource_problems,
    role_problems,
};
pub use extensions::{WorkerStorages, extension_warnings, storage_problems};
use extensions::{extension_problems, services_problems};
use parcels::{depots_declared, parcel_parse_problems, parcels_problems, read_rule_problems};
use sensors::{
    batch_in_a_step, event_key_problem, event_problems, not_for_the_master, sensor_problems,
    trigger_dag_expand_problems, trigger_dag_problems, wait_for_event_problems, wait_for_problems,
};

/// The exception name of the import error recorded for a file with an invalid DAG.
pub const INVALID_DAG_EXCEPTION: &str = schedr_model::runner::INVALID_DAG_EXCEPTION;

/// The exception name of the import error recorded for a path outside its root.
pub const INVALID_PATH_EXCEPTION: &str = schedr_model::runner::INVALID_PATH_EXCEPTION;

/// What is wrong with a task's own memory budget (decisions 436-438), if anything: only a
/// task with a process of its own has one (a wait step shares its host's), at least 16 MiB,
/// and a hard cap needs it (Codex's review of M4.15).
fn memory_problem(task: &schedr_model::Task) -> Option<String> {
    use schedr_model::TaskKind;
    let settings = &task.settings;
    let own = matches!(
        task.kind,
        TaskKind::Python { .. }
            | TaskKind::Command { .. }
            | TaskKind::Script { .. }
            | TaskKind::Extension { .. }
    );
    if !own && (settings.memory_bytes.is_some() || settings.hard_memory_limit) {
        return Some(
            "only a task running its own process has a memory budget (a wait step shares its \
             host's, `[watchers] memory_budget`)"
                .to_owned(),
        );
    }
    match settings.memory_bytes {
        Some(bytes) if bytes < MIN_TASK_MEMORY => {
            Some(format!("memory_bytes must be at least 16 MiB, got {bytes}"))
        }
        None if settings.hard_memory_limit => {
            Some("hard_memory_limit needs memory_bytes, the cap".to_owned())
        }
        _ => None,
    }
}

/// The smallest task memory budget: no Python process starts in less.
const MIN_TASK_MEMORY: u64 = 16 << 20;

/// What is wrong with a DAG parsed from `root`:`path`; empty when it is valid.
#[must_use]
pub fn dag_problems(dag: &Dag, root: &str, path: &str, master: SchedrVersion) -> Vec<String> {
    let mut problems = Vec::new();
    if !master.can_read(dag.produced_by) {
        problems.push(format!(
            "produced by schedr {}, which this master (schedr {master}) can't read",
            dag.produced_by
        ));
    }
    if dag.location.root != root || dag.location.path != path {
        problems.push(format!(
            "located at {}:{} in its DAG JSON, but parsed from {root}:{path}",
            dag.location.root, dag.location.path
        ));
    }
    if let Err(error) = FireTimes::new(&dag.trigger) {
        problems.push(format!("trigger: {error}"));
    }
    problems.extend(parcels_problems(dag));
    if dag.max_active_runs == Some(0) {
        problems.push("max_active_runs must be at least 1".to_owned());
    }
    if dag.max_active_tasks == Some(0) {
        problems.push("max_active_tasks must be at least 1".to_owned());
    }
    for task in &dag.tasks {
        for (name, limit) in [
            ("max_active", task.settings.max_active),
            ("max_active_per_run", task.settings.max_active_per_run),
        ] {
            if limit == Some(0) {
                problems.push(format!("task `{}`: {name} must be at least 1", task.id));
            }
        }
        if let Some(problem) = memory_problem(task) {
            problems.push(format!("task `{}`: {problem}", task.id));
        }
    }
    if let (Some(start), Some(end)) = (dag.trigger.start(), dag.trigger.end())
        && start > end
    {
        problems.push(format!("start ({start}) is after end ({end})"));
    }
    let mut seen = BTreeSet::new();
    for task in &dag.tasks {
        if !seen.insert(&task.id) {
            problems.push(format!("task `{}` is defined more than once", task.id));
        }
    }
    if let Some(params) = &dag.params {
        // A chained run takes its operator's params: no field needs a default.
        let scheduled = !matches!(
            dag.trigger,
            schedr_model::Trigger::None | schedr_model::Trigger::Chained { .. }
        );
        problems.extend(crate::params::problems(params, scheduled));
    }
    group_problems(dag, &mut problems);
    expand_problems(dag, &mut problems);
    param_problems(dag, &mut problems);
    shell_problems(dag, &mut problems);
    secret_problems(dag, &mut problems);
    event_problems(dag, &mut problems);
    edge_problems(dag, &seen, &mut problems);
    reference_problems(dag, &seen, &mut problems);
    first_of_problems(dag, &mut problems);
    resource_problems(dag, &seen, &mut problems);
    role_problems(dag, &mut problems);
    if let Some(cycle) = cycle(dag, &seen) {
        let names: Vec<String> = cycle.iter().map(|id| format!("`{id}`")).collect();
        problems.push(format!(
            "the tasks {} depend on each other in a cycle",
            names.join(", ")
        ));
    }
    problems
}

/// A shell command takes no placeholders (decision 99): a value in shell source can run as
/// code whatever the quoting, so values go in as arguments or environment variables.
fn shell_problems(dag: &Dag, problems: &mut Vec<String>) {
    for task in &dag.tasks {
        if let TaskKind::Command {
            command: CommandLine::Shell(template),
            ..
        } = &task.kind
            && template.0.iter().any(|p| matches!(p, TemplatePart::Ref(_)))
        {
            problems.push(format!(
                "task `{}`: a shell command takes no placeholders (the shell would read a value \
                 as code): pass values as arguments or in `env`",
                task.id
            ));
        }
    }
}

/// A cleanup of another kind than its task: run as it is, it would run the task again.
fn cleanup_problem(task: &Task) -> Option<String> {
    let id = &task.id;
    let run = &task.cleanup.as_ref()?.run;
    match (&task.kind, run) {
        (TaskKind::Sensor { .. }, _) => Some(format!(
            "task `{id}`: a wait step has no cleanup; use `finally` in its function"
        )),
        (TaskKind::Python { .. }, CleanupRun::Python)
        | (TaskKind::Command { .. }, CleanupRun::Command(_))
        | (TaskKind::Script { .. }, CleanupRun::Script { .. })
        | (TaskKind::Extension { .. }, CleanupRun::Extension) => None,
        (TaskKind::Python { .. }, CleanupRun::Command(_) | CleanupRun::Script { .. }) => Some(
            format!("task `{id}`: a Python task's cleanup is a function, not a command"),
        ),
        (TaskKind::Command { .. }, CleanupRun::Python | CleanupRun::Script { .. }) => Some(
            format!("task `{id}`: a command task's cleanup is a command, not `python`"),
        ),
        (TaskKind::Empty, _) => Some(format!(
            "task `{id}`: an empty task has nothing to clean up"
        )),
        (TaskKind::FirstOf { .. }, _) => {
            Some(format!("task `{id}`: first_of has nothing to clean up"))
        }
        (
            TaskKind::WaitFor { .. }
            | TaskKind::WaitForEvent { .. }
            | TaskKind::WaitForParcels { .. },
            _,
        ) => Some(format!("task `{id}`: wait_for has nothing to clean up")),
        (TaskKind::Parcel { .. }, _) => {
            Some(format!("task `{id}`: a Parcel has nothing to clean up"))
        }
        (TaskKind::TriggerDag { .. }, _) => Some(format!(
            "task `{id}`: a TriggerDagOperator has nothing to clean up"
        )),
        (TaskKind::Extension { .. }, _) => Some(format!(
            "task `{id}`: an extension task's cleanup is its plugin's (`extension`)"
        )),
        (_, CleanupRun::Extension) => Some(format!(
            "task `{id}`: an `extension` cleanup belongs to an extension task"
        )),
        (TaskKind::Script { .. }, _) => {
            Some(format!("task `{id}`: a script's cleanup is a script"))
        }
    }
}

/// Secrets (see archive/PROJECT.md, Secret storage): each name well formed, none in a command line
/// (it would show in the process list) nor mapped over, a whole secret only where a value
/// goes (an argument), not in text.
fn secret_problems(dag: &Dag, problems: &mut Vec<String>) {
    for task in &dag.tasks {
        let id = &task.id;
        for name in task.secret_references() {
            if let Err(error) = name.check() {
                problems.push(format!("task `{id}`: {error}"));
            }
        }
        problems.extend(cleanup_problem(task));
        for declared in &task.secrets {
            if let Err(error) = declared.check() {
                problems.push(format!("task `{id}`: secrets=: {error}"));
            }
        }
        for name in &task.connections {
            if let Err(error) = TaskId::new(name) {
                problems.push(format!("task `{id}`: connections=: `{name}`: {error}"));
            }
        }
        problems.extend(batch_in_a_step(task));
        problems.extend(services_problems(task));
        if let TaskKind::TriggerDag { dag: target, .. } = &task.kind
            && target == &dag.id
        {
            problems.push(format!(
                "task `{id}`: a TriggerDagOperator can't start a run of its own DAG `{target}` (a \
                 cycle)"
            ));
        }
        let mut in_text = kind_problems(task, problems);
        let mapped: Vec<&Value> = match &task.expand {
            Some(Expand::Product(over)) => over.iter().map(|m| &m.value).collect(),
            Some(Expand::Kwargs(over)) => vec![over],
            None => Vec::new(),
        };
        // What it maps over is written into its instances' arguments too.
        in_text.extend(mapped.iter().flat_map(|value| value_templates(value)));
        for template in in_text {
            for reference in template.references() {
                if let Reference::Secret(name) = reference
                    && name.key.is_none()
                {
                    problems.push(format!(
                        "task `{id}`: `{name}` is a whole secret (every key), which can't be \
                         written into text: name its key, `path#key`"
                    ));
                }
            }
        }
        if mapped
            .iter()
            .any(|v| matches!(v, Value::Ref(Reference::Secret(_))))
        {
            problems.push(format!(
                "task `{id}` is mapped over a secret: the number of instances can't depend on it"
            ));
        }
    }
}

/// The problems of the task's own kind (its command line, connections, arguments); the
/// templates it writes secrets into as text.
fn kind_problems<'a>(task: &'a Task, problems: &mut Vec<String>) -> Vec<&'a Template> {
    let id = &task.id;
    let mut in_text: Vec<&Template> = Vec::new();
    match &task.kind {
        TaskKind::Command {
            command,
            env,
            connection_env,
            ..
        } => {
            for (prefix, name) in connection_env {
                if let Err(error) = schedr_model::connection::check_prefix(prefix) {
                    problems.push(format!("task `{id}`: connections=: {error}"));
                }
                if !task.connections.contains(name) {
                    problems.push(format!(
                        "task `{id}`: connections=: `{prefix}` names `{name}`, which the \
                         task doesn't declare"
                    ));
                }
            }
            let cleanup = task.cleanup_command().into_iter();
            for template in command
                .templates()
                .into_iter()
                .chain(cleanup.flat_map(CommandLine::templates))
            {
                for reference in template.references() {
                    if let Reference::Secret(name) = reference {
                        problems.push(format!(
                            "task `{id}`: `{name}` in the command line (anyone on the \
                             machine could read it in the process list): pass it in `env`, \
                             or declare it in `secrets=` and read it with `schedr task-ctx \
                             secret get`"
                        ));
                    }
                }
            }
            in_text.extend(env.values());
        }
        TaskKind::Script { args, env, .. } => {
            for reference in args
                .iter()
                .chain(task.cleanup_script_args())
                .flat_map(Template::references)
            {
                if let Reference::Secret(name) = reference {
                    problems.push(format!(
                        "task `{id}`: `{name}` in the arguments (anyone on the machine could \
                         read it in the process list): pass it in `env`, or declare it in \
                         `secrets` and read it with `schedr task-ctx secret get`"
                    ));
                }
            }
            in_text.extend(env.values());
        }
        TaskKind::Python { arguments, .. } => {
            for value in arguments.values() {
                in_text.extend(value_templates(value));
            }
        }
        TaskKind::Sensor { arguments, .. } => {
            for value in arguments.values() {
                in_text.extend(value_templates(value));
            }
            sensor_problems(task, problems);
        }
        TaskKind::WaitFor {
            max_wait_ms,
            run_of,
        } => wait_for_problems(task, run_of, *max_wait_ms, problems),
        TaskKind::WaitForEvent { event, max_wait_ms } => {
            wait_for_event_problems(task, event, *max_wait_ms, problems);
        }
        TaskKind::TriggerDag {
            params,
            max_wait_ms,
            wait,
            planned_for,
            ..
        } => trigger_dag_problems(
            task,
            (*max_wait_ms, *wait),
            params,
            planned_for.as_ref(),
            problems,
        ),
        // Parcels' kinds are checked with the DAG's readers (`parcels_problems`).
        TaskKind::Empty
        | TaskKind::FirstOf { .. }
        | TaskKind::WaitForParcels { .. }
        | TaskKind::Parcel { .. } => {}
        TaskKind::Extension {
            name,
            version,
            payload,
            arguments,
            ..
        } => extension_problems(id, (name, version), (payload, arguments), problems),
    }
    in_text
}

/// The templates inside a value, at any depth.
fn value_templates(value: &Value) -> Vec<&Template> {
    match value {
        Value::Template(template) => vec![template],
        Value::List(items) => items.iter().flat_map(value_templates).collect(),
        Value::Map(entries) => entries.values().flat_map(value_templates).collect(),
        Value::Literal(_) | Value::Ref(_) => Vec::new(),
    }
}

/// Mapped tasks (decision 69): a Python task only, not a `@branch`, with something to vary
/// over, never an argument both fixed and mapped, or mapped twice.
fn expand_problems(dag: &Dag, problems: &mut Vec<String>) {
    for task in &dag.tasks {
        let Some(expand) = &task.expand else {
            continue;
        };
        if let TaskKind::TriggerDag {
            params,
            planned_for,
            ..
        } = &task.kind
        {
            let fixed = (!params.is_empty(), planned_for.is_some());
            trigger_dag_expand_problems(task, expand, fixed, problems);
            continue;
        }
        let TaskKind::Python {
            arguments, branch, ..
        } = &task.kind
        else {
            // Of the operators, only a TriggerDagOperator (decision 406).
            problems.push(format!(
                "task `{}`: only a @task function or a TriggerDagOperator can be mapped \
                 (`.expand()`)",
                task.id
            ));
            continue;
        };
        if *branch {
            problems.push(format!(
                "task `{}`: a @branch task can't be mapped (`.expand()`)",
                task.id
            ));
        }
        if let Expand::Kwargs(over) = expand {
            let fixed: std::collections::BTreeSet<&str> = kwargs_names(over)
                .into_iter()
                .flatten()
                .filter(|name| arguments.contains_key(*name))
                .collect();
            for name in fixed {
                problems.push(format!(
                    "task `{}`: argument `{name}` is both fixed (`.partial()`) and mapped \
                     (`.expand_kwargs()`)",
                    task.id
                ));
            }
        }
        if let Expand::Product(over) = expand {
            if over.is_empty() {
                problems.push(format!("task `{}`: `.expand()` names no argument", task.id));
            }
            let mut seen = std::collections::BTreeSet::new();
            for name in over.iter().map(|m| m.name.as_str()) {
                if arguments.contains_key(name) {
                    problems.push(format!(
                        "task `{}`: argument `{name}` is both fixed (`.partial()`) and mapped \
                         (`.expand()`)",
                        task.id
                    ));
                }
                if !seen.insert(name) {
                    problems.push(format!(
                        "task `{}`: argument `{name}` is mapped twice (`.expand()`)",
                        task.id
                    ));
                }
            }
        }
    }
}

/// The names each dict of an `.expand_kwargs()` list written in the DAG gives (an upstream
/// output's are unknown: none).
fn kwargs_names(over: &Value) -> Vec<Vec<&str>> {
    match over {
        Value::Literal(serde_json::Value::Array(items)) => items
            .iter()
            .filter_map(serde_json::Value::as_object)
            .map(|item| item.keys().map(String::as_str).collect())
            .collect(),
        Value::List(items) => items
            .iter()
            .filter_map(|item| match item {
                Value::Map(entries) => Some(entries.keys().map(String::as_str).collect()),
                Value::Literal(serde_json::Value::Object(entries)) => {
                    Some(entries.keys().map(String::as_str).collect())
                }
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// `dag_ctx.params` references (decision 138): the DAG declares params, each path exists in
/// their type, and none is mapped over (the number of instances would depend on it).
fn param_problems(dag: &Dag, problems: &mut Vec<String>) {
    for task in &dag.tasks {
        for reference in task.references() {
            let Reference::Param { path } = reference else {
                continue;
            };
            if let Some(why) = param_missing(dag, path) {
                problems.push(format!(
                    "task `{}` uses `{}`, {why}",
                    task.id,
                    param_label(path)
                ));
            }
        }
        let mapped: Vec<&Value> = match &task.expand {
            Some(Expand::Product(over)) => over.iter().map(|m| &m.value).collect(),
            Some(Expand::Kwargs(over)) => vec![over],
            None => Vec::new(),
        };
        if mapped
            .iter()
            .any(|v| matches!(v, Value::Ref(Reference::Param { .. })))
        {
            problems.push(format!(
                "task `{}` is mapped over the run's params: the number of instances can't \
                 depend on them",
                task.id
            ));
        }
    }
}

/// `dag_ctx.params` with a path, as written in Python.
/// Why `dag_ctx.params` at `path` isn't one of the DAG's params, if it isn't.
fn param_missing(dag: &Dag, path: &[schedr_model::PathElem]) -> Option<&'static str> {
    let Some(params) = &dag.params else {
        return Some("but the DAG declares no params (`Dag(params=...)`)");
    };
    let mut ty = Some(&params.ty);
    for step in path {
        ty = ty.and_then(|t| match step {
            schedr_model::PathElem::Field(name) => t.field(name),
            schedr_model::PathElem::Index(i) => t.element(*i),
        });
    }
    ty.is_none().then_some("which the DAG's params don't have")
}

/// A reader's `key` and `in_reply_to` references checked as a step's arguments are (agy's
/// review of M5.5d1 and d3): a param the DAG has, `dag_ctx.event` only where a trigger brings
/// one.
fn reader_reference_problems(
    dag: &Dag,
    who: &str,
    spec: &schedr_model::parcels::Reader,
) -> Vec<String> {
    let mut problems = Vec::new();
    for (name, value) in [("key", &spec.key), ("in_reply_to", &spec.in_reply_to)] {
        for reference in value.iter().flat_map(|v| v.references()) {
            match reference {
                Reference::Param { path } => {
                    if let Some(why) = param_missing(dag, path) {
                        problems.push(format!(
                            "{who}: its reader's `{name}` uses `{}`, {why}",
                            param_label(path)
                        ));
                    }
                }
                Reference::DagCtx { field } if field.is_event() && !dag.trigger.brings_event() => {
                    problems.push(format!(
                        "{who}: its reader's `{name}` uses dag_ctx.event, but no event trigger \
                         starts the DAG's runs"
                    ));
                }
                _ => {}
            }
        }
    }
    problems
}

fn param_label(path: &[schedr_model::PathElem]) -> String {
    let mut label = "dag_ctx.params".to_owned();
    for step in path {
        match step {
            schedr_model::PathElem::Field(name) => {
                label.push('.');
                label.push_str(name);
            }
            schedr_model::PathElem::Index(i) => {
                label.push('[');
                label.push_str(&i.to_string());
                label.push(']');
            }
        }
    }
    label
}

/// What a parse's files are checked against.
#[derive(Debug, Clone, Copy)]
pub struct Checks<'a> {
    /// The master's schedr version: it must read the DAGs' JSON.
    pub master: SchedrVersion,
    /// The master's message limit: a task whose output can't fit it is refused (B33).
    pub max_message_size: usize,
    /// The secret storages of the worker that parsed them: a DAG naming another is refused, or
    /// reading the default one where it has none (decision 511); none when unknown (not
    /// checked).
    pub secret_storages: Option<&'a WorkerStorages>,
    /// The master's notification settings: a DAG's `notify=` is checked against them; none
    /// when unknown (not checked).
    pub notifications: Option<&'a crate::notifications::Notifications>,
    /// The extensions the connected workers offer, by name and version (decision 510): a DAG
    /// asking for one none offers is warned about, not refused (one may connect later); none
    /// when unknown (not checked).
    pub extensions: Option<&'a BTreeSet<crate::workers::ExtensionRef>>,
    /// The names of `[parcels.contacts]` (decision 549): a `Parcel(to=Contact(...))` naming
    /// another is refused; none when unknown (not checked).
    pub contacts: Option<&'a BTreeSet<String>>,
}

/// Each depot's read rules, with where each is declared (`DAG `id` (file:line)`): more than
/// one rule for a name in one parse is refused (decision notes 121 and 124); places only name
/// them.
type Declarations = BTreeMap<String, BTreeSet<(String, String)>>;

impl Checks<'_> {
    /// Checks without secret storages.
    #[must_use]
    pub const fn new(master: SchedrVersion, max_message_size: usize) -> Self {
        Self {
            master,
            max_message_size,
            secret_storages: None,
            notifications: None,
            extensions: None,
            contacts: None,
        }
    }
}

/// Checks the files of a parse of `root`: a file whose path isn't inside the root, or that
/// defines an invalid DAG, gets an import error listing the problems and no DAGs.
#[must_use]
pub fn validate_files(root: &str, files: Vec<ParsedFile>, checks: &Checks<'_>) -> Vec<ParsedFile> {
    // Each file on its own first: a file failing keeps its last DAGs, whose declarations
    // count instead of its new ones (agy's third review of M5.5d1 and d3).
    let mut files: Vec<ParsedFile> = files
        .into_iter()
        .map(|file| validate_file(root, file, checks))
        .collect();
    // Then the parse's: a depot's read rules agree within it (decision note 121), known
    // exactly. Across the deployment (other roots, files kept from an earlier parse) nothing
    // is predicted: readers stored disagreeing read the depot `all`, shown as a problem
    // (decision note 124).
    let declared = depots_declared(&files);
    for file in &mut files {
        let problems: Vec<String> = file
            .dags
            .iter()
            .flat_map(|dag| {
                read_rule_problems(dag, &declared)
                    .into_iter()
                    .map(move |p| format!("DAG `{}`: {p}", dag.id))
            })
            .collect();
        if !problems.is_empty() {
            file.dags.clear();
            file.error = Some(ErrorSummary {
                exception: INVALID_DAG_EXCEPTION.to_owned(),
                message: problems.join("\n"),
                traceback: String::new(),
            });
        }
    }
    files
}

/// The connections a root's DAGs declare checked against the root's own (decision 179): a
/// file declaring one that isn't defined (or is defined twice) fails, as the attempt would.
/// Only over a whole root's files: one file alone doesn't see its siblings' connections.
#[must_use]
pub fn connection_problems(files: Vec<ParsedFile>) -> Vec<ParsedFile> {
    let registry = schedr_model::connection::Registry::of(&files);
    files
        .into_iter()
        .map(|mut file| {
            let problems: Vec<String> = file
                .dags
                .iter()
                .flat_map(|dag| {
                    registry
                        .problems(dag)
                        .into_iter()
                        .map(|p| format!("DAG `{}`: {p}", dag.id))
                })
                .collect();
            if !problems.is_empty() {
                file.dags.clear();
                file.error = Some(ErrorSummary {
                    exception: INVALID_DAG_EXCEPTION.to_owned(),
                    message: problems.join("\n"),
                    traceback: String::new(),
                });
            }
            file
        })
        .collect()
}

/// Each `TriggerDagOperator` checked against its target, over a whole root's files, for
/// `schedr dags check` only (decision 398): a target in the root that doesn't let its DAG start
/// it (not `trigger=Chained()`, or `Chained(by=...)` not naming it) makes the operator's file
/// fail; a target no file defines is a warning (it may be in a root not parsed yet, decision
/// 379). The master doesn't: one DAG's edit would stop another's file loading; its task fails
/// when it runs instead.
#[must_use]
pub fn target_problems(files: Vec<ParsedFile>) -> Vec<ParsedFile> {
    let triggers: BTreeMap<DagId, schedr_model::Trigger> = files
        .iter()
        .flat_map(|f| f.dags.iter().map(|d| (d.id.clone(), d.trigger.clone())))
        .collect();
    files
        .into_iter()
        .map(|mut file| {
            let mut problems = Vec::new();
            for dag in &file.dags {
                for task in &dag.tasks {
                    let TaskKind::TriggerDag { dag: target, .. } = &task.kind else {
                        continue;
                    };
                    let at = format!("DAG `{}`, task `{}`", dag.id, task.id);
                    match triggers.get(target) {
                        None => file.warnings.push(format!(
                            "{at}: no DAG `{target}` in this root; if it is in another, it runs \
                             once that root is parsed, else the task fails"
                        )),
                        Some(trigger) if !trigger.chained_from(&dag.id) => problems.push(format!(
                            "{at}: DAG `{target}` isn't started by this DAG: a TriggerDagOperator \
                             starts only a DAG with `trigger=Chained()` (or `Chained(by=[...])` \
                             naming `{}`)",
                            dag.id
                        )),
                        Some(_) => {}
                    }
                }
            }
            if !problems.is_empty() {
                file.dags.clear();
                file.error = Some(ErrorSummary {
                    exception: INVALID_DAG_EXCEPTION.to_owned(),
                    message: problems.join("\n"),
                    traceback: String::new(),
                });
            }
            file
        })
        .collect()
}

/// Room a worker's `Finished` needs besides the output (ids, the summary, framing).
const RESULT_OVERHEAD: u64 = 64 * 1024;

/// The tasks whose output can't reach the master: a result past its message limit
/// (`[grpc] max_message_size`) would end the worker's stream (B33). A command's
/// output holds stdout and stderr, each up to its `max_output_size`.
#[must_use]
pub fn output_problems(dag: &Dag, max_message_size: usize) -> Vec<String> {
    let limit = u64::try_from(max_message_size).unwrap_or(u64::MAX);
    // A trigger's events go the same way, a batch filled to its limit (Grok's review).
    let trigger = match &dag.trigger {
        schedr_model::Trigger::Event { task, .. } => Some(task.as_ref()),
        _ => None,
    };
    dag.tasks
        .iter()
        .chain(trigger)
        .filter_map(|task| {
            let streams = match task.kind {
                TaskKind::Empty
                | TaskKind::FirstOf { .. }
                | TaskKind::WaitFor { .. }
                | TaskKind::WaitForEvent { .. }
                | TaskKind::WaitForParcels { .. }
                | TaskKind::Parcel { .. }
                | TaskKind::TriggerDag { .. } => {
                    return None;
                }
                TaskKind::Command { .. } | TaskKind::Script { .. } => 2,
                // A plugin's typed output, as a Python task's (decision 510).
                TaskKind::Python { .. } | TaskKind::Sensor { .. } | TaskKind::Extension { .. } => 1,
            };
            let size = task.settings.max_output_size;
            let needed = size.saturating_mul(streams).saturating_add(RESULT_OVERHEAD);
            (needed > limit).then(|| {
                let each = if streams == 2 {
                    " (stdout and stderr each)"
                } else {
                    ""
                };
                format!(
                    "task `{}`: max_output_size {}{each} can't reach the master, which accepts \
                     results up to {} ([grpc] max_message_size, less 64 KiB for the \
                     rest of the result): lower max_output_size, or raise the setting",
                    task.id,
                    shown_size(size),
                    shown_size(limit.saturating_sub(RESULT_OVERHEAD) / streams),
                )
            })
        })
        .collect()
}

/// A size as people read it: whole MiB or KiB when exact, else bytes.
fn shown_size(bytes: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * 1024;
    if bytes >= MIB && bytes.is_multiple_of(MIB) {
        format!("{} MiB", bytes / MIB)
    } else if bytes >= KIB && bytes.is_multiple_of(KIB) {
        format!("{} KiB", bytes / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn validate_file(root: &str, mut file: ParsedFile, checks: &Checks<'_>) -> ParsedFile {
    if !inside_root(&file.path) {
        // Its connections too: a test imports a connection's file by its path.
        file.dags.clear();
        file.connections.clear();
        file.error = Some(ErrorSummary {
            exception: INVALID_PATH_EXCEPTION.to_owned(),
            message: format!("`{}` isn't a relative path inside the root", file.path),
            traceback: String::new(),
        });
        return file;
    }
    if file.error.is_some() {
        // Failed to import: nothing of it counts, whatever it reported.
        file.dags.clear();
        file.connections.clear();
        return file;
    }
    let mut problems: Vec<String> = Vec::new();
    file.connections.retain(|def| {
        let size = serde_json::to_vec(def).map_or(usize::MAX, |json| json.len());
        if size <= schedr_model::connection::MAX_CONNECTION_SIZE {
            return true;
        }
        problems.push(format!(
            "connection `{}`: its values take {size} bytes, over the 1 MiB a connection may \
             hold (they travel with each task opening it); give bigger data to the task",
            def.name
        ));
        false
    });
    problems.extend(file.dags.iter().flat_map(|dag| {
        let mut problems = dag_problems(dag, root, &file.path, checks.master);
        problems.extend(output_problems(dag, checks.max_message_size));
        problems.extend(parcel_parse_problems(dag, checks.contacts));
        if let Some(storages) = checks.secret_storages {
            problems.extend(storage_problems(dag, storages));
        }
        if let Some(notifications) = checks.notifications {
            problems.extend(notifications.problems(dag));
        }
        problems
            .into_iter()
            .map(move |p| format!("DAG `{}`: {p}", dag.id))
    }));
    if !problems.is_empty() {
        file.dags.clear();
        file.error = Some(ErrorSummary {
            exception: INVALID_DAG_EXCEPTION.to_owned(),
            message: problems.join("\n"),
            traceback: String::new(),
        });
    } else if let Some(offered) = checks.extensions {
        let warnings: Vec<String> = file
            .dags
            .iter()
            .flat_map(|dag| extension_warnings(dag, offered))
            .collect();
        // A parse's warnings aren't stored: said in the master's log, where an operator looks
        // for why a task waits; the task itself ends `unschedulable` once each worker said no.
        for warning in &warnings {
            tracing::warn!(file = %file.path, "{warning}");
        }
        file.warnings.extend(warnings);
    }
    file
}

fn inside_root(path: &str) -> bool {
    !path.is_empty()
        && !path.contains('\\')
        && Path::new(path)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}
