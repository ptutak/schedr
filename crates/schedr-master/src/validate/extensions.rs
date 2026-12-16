//! Extensions' checks: their tasks and services, and the storages a worker offers.

use super::{BTreeMap, BTreeSet, Dag, Reference, SecretDecl, Task, TaskId, TaskKind, Value};
use crate::workers::ExtensionRef;

/// A worker's secret storages, as its `Register` says: their names, and whether one is the
/// default (`None` from an older worker: not checked).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerStorages {
    /// The configured storages.
    pub names: BTreeSet<String>,
    /// Whether `secrets[...]` without a storage can be read there.
    pub has_default: Option<bool>,
}

impl WorkerStorages {
    /// What `register` says.
    #[must_use]
    pub fn of(register: &schedr_proto::pb::Register) -> Self {
        Self {
            names: register.secret_storages.iter().cloned().collect(),
            has_default: register
                .default_secret_storage
                .as_ref()
                .map(|name| !name.is_empty()),
        }
    }
}

/// The services a task, sensor or trigger calls (decision 536): each an extension's name, once,
/// at one or more versions.
pub(super) fn services_problems(task: &Task) -> Vec<String> {
    let id = &task.id;
    let mut problems = Vec::new();
    let mut seen = BTreeSet::new();
    for service in &task.settings.services {
        let name = &service.name;
        if let Err(error) = schedr_model::task::check_extension_name(name) {
            problems.push(format!(
                "task `{id}`: the service `{name}` it calls: {error}"
            ));
        }
        if !seen.insert(name) {
            problems.push(format!("task `{id}`: the service `{name}` is listed twice"));
        }
        if service.versions.is_empty() {
            problems.push(format!(
                "task `{id}`: the service `{name}` it calls has no version it may be called at"
            ));
        }
        for version in &service.versions {
            if let Err(error) = schedr_model::task::check_extension_version(version) {
                problems.push(format!("task `{id}`: the service `{name}`: {error}"));
            }
        }
    }
    problems
}

/// An extension task's name, version and payload (decision 510): a name as `[extensions.<name>]`
/// takes, a version of printable text, a payload under the size a connection may hold (it travels
/// with each attempt).
pub(super) fn extension_problems(
    id: &TaskId,
    (name, version): (&str, &str),
    (payload, arguments): (&serde_json::Value, &BTreeMap<String, Value>),
    problems: &mut Vec<String>,
) {
    // Its arguments are resolved by the worker before its secrets are fetched; a plugin reads
    // its own through `secrets=` (decision 538).
    if arguments
        .values()
        .flat_map(Value::references)
        .any(|r| matches!(r, Reference::Secret(_)))
    {
        problems.push(format!(
            "task `{id}`: an extension task's arguments can't refer to a secret; declare it \
             with `secrets=` and read it in the plugin"
        ));
    }
    if let Err(error) = schedr_model::task::check_extension_name(name) {
        problems.push(format!("task `{id}`: extension `{name}`: {error}"));
    }
    if let Err(error) = schedr_model::task::check_extension_version(version) {
        problems.push(format!("task `{id}`: extension `{name}`: its {error}"));
    }
    let size = serde_json::to_vec(payload).map_or(usize::MAX, |json| json.len());
    if size > schedr_model::task::MAX_EXTENSION_PAYLOAD {
        problems.push(format!(
            "task `{id}`: extension `{name}`: its payload takes {size} bytes, over the 1 MiB it \
             may hold (it travels with each attempt); give bigger data to the plugin another way"
        ));
    }
}

/// The secret storages a DAG names that the worker that parsed it hasn't configured, and, where
/// it has no default storage, the secrets it reads from the default (decision 511: refused when
/// parsed, not failing each task at run time).
#[must_use]
pub fn storage_problems(dag: &Dag, worker: &WorkerStorages) -> Vec<String> {
    let storages = &worker.names;
    let mut problems = Vec::new();
    for task in &dag.tasks {
        let reads_default = task
            .secret_references()
            .into_iter()
            .any(|name| name.storage.is_none())
            || task.secrets.iter().any(|decl| decl.storage().is_none());
        if reads_default && worker.has_default == Some(false) {
            problems.push(format!(
                "task `{}`: it reads secrets from the default storage, and the worker that \
                 parsed it has none (`[secret_storage]` in the workers' configuration: Vault, or \
                 `db` with the database and the key, decision 511)",
                task.id
            ));
        }
        let named = task
            .secret_references()
            .into_iter()
            .filter_map(|name| name.storage.as_deref())
            .chain(task.secrets.iter().filter_map(SecretDecl::storage));
        let mut seen = BTreeSet::new();
        for storage in named {
            if !storages.contains(storage) && seen.insert(storage) {
                let known = if storages.is_empty() {
                    "none".to_owned()
                } else {
                    storages
                        .iter()
                        .map(|s| format!("`{s}`"))
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                problems.push(format!(
                    "task `{}`: no secret storage `{storage}` on the worker that parsed it \
                     (configured: {known}; `[secret_storage.{storage}]` in the workers' \
                     configuration)",
                    task.id
                ));
            }
        }
    }
    problems
}

/// The extension tasks of `dag` no connected worker offers at their version (decision 510).
#[must_use]
pub fn extension_warnings(dag: &Dag, offered: &BTreeSet<ExtensionRef>) -> Vec<String> {
    dag.tasks
        .iter()
        .filter_map(|task| match &task.kind {
            TaskKind::Extension { name, version, .. }
                if !offered
                    .iter()
                    .any(|offer| offer.name == *name && offer.version == *version) =>
            {
                Some(format!(
                    "DAG `{}`: task `{}`: no connected worker offers extension `{name}` \
                     {version} ([extensions.{name}] on a worker of its queue): it waits until one \
                     does",
                    dag.id, task.id
                ))
            }
            _ => None,
        })
        .collect()
}
