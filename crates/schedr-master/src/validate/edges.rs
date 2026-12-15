//! Edges' and resources' checks: groups, edge kinds, resources, roles, `first_of`, references
//! and cycles.

use super::{
    BTreeMap, BTreeSet, Dag, EdgeKind, Reference, ResourceRole, TaskId, TaskKind, TypeDesc, mapping,
};

/// Groups (decision 64): unique, each parent a group of the DAG, no group inside itself, and
/// each task's group declared.
pub(super) fn group_problems(dag: &Dag, problems: &mut Vec<String>) {
    let mut parents: BTreeMap<&str, Option<&str>> = BTreeMap::new();
    for group in &dag.groups {
        if parents
            .insert(group.id.as_str(), group.parent.as_deref())
            .is_some()
        {
            problems.push(format!("group `{}` is defined more than once", group.id));
        }
    }
    for group in &dag.groups {
        if let Some(parent) = &group.parent
            && !parents.contains_key(parent.as_str())
        {
            problems.push(format!(
                "group `{}`: its parent `{parent}` isn't a group of the DAG",
                group.id
            ));
        }
        // Up the chain of parents: back to this group is a cycle.
        let mut at = group.parent.as_deref();
        for _ in 0..parents.len() {
            match at {
                Some(id) if id == group.id => {
                    problems.push(format!("group `{}` is nested inside itself", group.id));
                    break;
                }
                Some(id) => at = parents.get(id).copied().flatten(),
                None => break,
            }
        }
    }
    for task in &dag.tasks {
        if let Some(group) = &task.group
            && !parents.contains_key(group.as_str())
        {
            problems.push(format!(
                "task `{}`: its group `{group}` isn't a group of the DAG",
                task.id
            ));
        }
    }
}

pub(super) fn edge_problems(dag: &Dag, tasks: &BTreeSet<&TaskId>, problems: &mut Vec<String>) {
    let branches: BTreeSet<&TaskId> = dag
        .tasks
        .iter()
        .filter(|task| matches!(task.kind, TaskKind::Python { branch: true, .. }))
        .map(|task| &task.id)
        .collect();
    let group_of = |id: &TaskId| dag.task(id).and_then(|t| t.group.as_deref());
    // An order edge out of the group a branch is in: made by a dependency on a group that
    // ends with the branch, taken once it ran, whatever it chose (decision 94).
    let out_of_its_group = |from: &TaskId, to: &TaskId| {
        group_of(from).is_some_and(|group| {
            group_of(to).is_none_or(|g| g != group && !g.starts_with(&format!("{group}.")))
        })
    };
    for edge in &dag.edges {
        for end in [&edge.from, &edge.to] {
            if !tasks.contains(end) {
                problems.push(format!(
                    "edge `{}` -> `{}`: no task `{end}`",
                    edge.from, edge.to
                ));
            }
        }
        if edge.from == edge.to {
            problems.push(format!("task `{}` depends on itself", edge.from));
        }
        let from_branch = branches.contains(&edge.from);
        if edge.kind == EdgeKind::Selection && !from_branch {
            problems.push(format!(
                "edge `{}` -> `{}`: a selection edge, but `{}` isn't a `@branch` task",
                edge.from, edge.to, edge.from
            ));
        } else if edge.kind != EdgeKind::Selection
            && from_branch
            && !(edge.kind == EdgeKind::Order && out_of_its_group(&edge.from, &edge.to))
        {
            problems.push(format!(
                "edge `{}` -> `{}`: of kind `{}`, but every edge from the `@branch` task `{}` must \
                 be a selection edge (or an order edge out of its group, decision 94)",
                edge.from,
                edge.to,
                edge_kind_name(edge.kind),
                edge.from
            ));
        }
    }
}

/// An edge kind as DAG JSON writes it.
pub(super) const fn edge_kind_name(kind: EdgeKind) -> &'static str {
    match kind {
        EdgeKind::Data => "data",
        EdgeKind::Order => "order",
        EdgeKind::Selection => "selection",
        EdgeKind::Requirement => "requirement",
    }
}

/// Each resource's parts and users are tasks of the DAG; a task is one resource's part at most.
pub(super) fn resource_problems(dag: &Dag, tasks: &BTreeSet<&TaskId>, problems: &mut Vec<String>) {
    let mut parts = BTreeSet::new();
    for resource in &dag.resources {
        for part in [&resource.setup, &resource.cleanup] {
            if !parts.insert(part) {
                problems.push(format!("task `{part}` is a part of two resources"));
            }
        }
        for task in [&resource.setup, &resource.cleanup]
            .into_iter()
            .chain(&resource.users)
        {
            if !tasks.contains(task) {
                problems.push(format!(
                    "resource `{}`: `{task}` isn't a task of the DAG",
                    resource.setup
                ));
            }
        }
        if resource.users.contains(&resource.setup) || resource.users.contains(&resource.cleanup) {
            problems.push(format!(
                "resource `{}`: a part of it can't be its user",
                resource.setup
            ));
        }
        if !dag.edges.iter().any(|e| {
            e.from == resource.setup
                && e.to == resource.cleanup
                && matches!(e.kind, EdgeKind::Data | EdgeKind::Requirement)
        }) {
            problems.push(format!(
                "resource `{}`: no data or requirement edge to its cleanup `{}`",
                resource.setup, resource.cleanup
            ));
        }
        // The cleanup waits for `users`: the edges and the list must say the same.
        let joined: BTreeSet<&TaskId> = dag
            .edges
            .iter()
            .filter(|e| {
                e.from == resource.setup
                    && e.to != resource.cleanup
                    && matches!(e.kind, EdgeKind::Data | EdgeKind::Requirement)
            })
            .map(|e| &e.to)
            .collect();
        let listed: BTreeSet<&TaskId> = resource
            .users
            .iter()
            .filter(|user| **user != resource.setup && **user != resource.cleanup)
            .collect();
        for task in joined.symmetric_difference(&listed) {
            problems.push(format!(
                "resource `{}`: its users and the edges from it differ on `{task}`",
                resource.setup
            ));
        }
        if let Some(setup) = dag.task(&resource.setup)
            && let TaskKind::Command { resource: None, .. } = &setup.kind
        {
            problems.push(format!(
                "resource `{}`: a command setup must report its value (a `CommandResource`)",
                resource.setup
            ));
        }
        for part in [&resource.setup, &resource.cleanup] {
            if dag.task(part).is_some_and(|t| t.expand.is_some()) {
                problems.push(format!(
                    "resource `{}`: `{part}` can't be mapped",
                    resource.setup
                ));
            }
        }
    }
}

/// A command's resource role must match the DAG's resources: what `resource set|get` allows
/// and what the master sends the cleanup follow from it.
pub(super) fn role_problems(dag: &Dag, problems: &mut Vec<String>) {
    for task in &dag.tasks {
        let TaskKind::Command {
            resource: Some(role),
            ..
        } = &task.kind
        else {
            continue;
        };
        let id = &task.id;
        match role {
            ResourceRole::Setup => {
                if !dag.resources.iter().any(|r| &r.setup == id) {
                    problems.push(format!(
                        "task `{id}`: a resource setup, but no resource has it as its setup"
                    ));
                }
                if task.output_type == TypeDesc::ProcessResult {
                    problems.push(format!(
                        "task `{id}`: a resource's value can't be a command's result"
                    ));
                }
            }
            ResourceRole::Cleanup { setup } => {
                if !dag
                    .resources
                    .iter()
                    .any(|r| &r.cleanup == id && &r.setup == setup)
                {
                    problems.push(format!(
                        "task `{id}`: the cleanup of `{setup}`, but it isn't that resource's \
                         cleanup"
                    ));
                }
            }
        }
    }
}

/// What a `first_of` or `at_least` needs (decision 347): options to choose from, each a whole
/// task's one value, and a count they can reach.
pub(super) fn first_of_problems(dag: &Dag, problems: &mut Vec<String>) {
    for task in &dag.tasks {
        let TaskKind::FirstOf { at_least } = task.kind else {
            continue;
        };
        let id = &task.id;
        let options: Vec<&TaskId> = dag
            .edges_into(id)
            .filter(|e| e.kind != EdgeKind::Requirement)
            .map(|e| &e.from)
            .collect();
        if dag.edges_into(id).any(|e| e.kind == EdgeKind::Order) {
            problems.push(format!(
                "task `{id}`: nothing can be ordered before first_of: what it waits for are the \
                 tasks it was given"
            ));
        }
        let distinct: BTreeSet<&TaskId> = options.iter().copied().collect();
        if distinct.len() < 2 || distinct.len() != options.len() {
            problems.push(format!(
                "task `{id}`: first_of needs at least two different tasks to choose from"
            ));
        }
        for option in &distinct {
            if dag.task(option).is_some_and(mapping::is_mapped) {
                problems.push(format!(
                    "task `{id}`: `{option}` is mapped, so it has no one value to choose"
                ));
            }
        }
        if at_least
            .is_some_and(|n| n == 0 || usize::try_from(n).unwrap_or(usize::MAX) > options.len())
        {
            problems.push(format!(
                "task `{id}`: at_least can't be reached with {} tasks to choose from",
                options.len()
            ));
        }
        if mapping::is_mapped(task) {
            problems.push(format!("task `{id}`: first_of can't be mapped"));
        }
    }
}

pub(super) fn reference_problems(dag: &Dag, tasks: &BTreeSet<&TaskId>, problems: &mut Vec<String>) {
    for task in &dag.tasks {
        let mut reported = BTreeSet::new();
        for reference in task.references() {
            let Reference::Output { task: upstream, .. } = reference else {
                continue;
            };
            if !reported.insert(upstream) {
                continue;
            }
            if !tasks.contains(upstream) {
                problems.push(format!(
                    "task `{}` uses the output of `{upstream}`, which isn't a task of the DAG",
                    task.id
                ));
            } else if !dag.edges.iter().any(|e| {
                // A branch's output reaches its targets along their selection edges.
                matches!(e.kind, EdgeKind::Data | EdgeKind::Selection)
                    && &e.from == upstream
                    && e.to == task.id
            }) {
                problems.push(format!(
                    "task `{}` uses the output of `{upstream}` without a data edge from it",
                    task.id
                ));
            }
        }
    }
}

/// The tasks on or behind a cycle, in ID order (Kahn's algorithm leaves them over).
pub(super) fn cycle<'a>(dag: &'a Dag, tasks: &BTreeSet<&'a TaskId>) -> Option<Vec<&'a TaskId>> {
    let mut incoming: BTreeMap<&TaskId, usize> = tasks.iter().map(|id| (*id, 0)).collect();
    // A cleanup waits for its resource's users, with no edge saying so.
    let waits = dag
        .resources
        .iter()
        .flat_map(|r| r.users.iter().map(move |user| (user, &r.cleanup)));
    let edges: BTreeSet<(&TaskId, &TaskId)> = dag
        .edges
        .iter()
        .map(|e| (&e.from, &e.to))
        .chain(waits)
        .filter(|(from, to)| tasks.contains(from) && tasks.contains(to))
        .collect();
    for (_, to) in &edges {
        *incoming.entry(to).or_default() += 1;
    }
    let mut ready: Vec<&TaskId> = incoming
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(id, _)| *id)
        .collect();
    while let Some(id) = ready.pop() {
        incoming.remove(id);
        for (_, to) in edges.iter().filter(|(from, _)| *from == id) {
            if let Some(n) = incoming.get_mut(to) {
                *n -= 1;
                if *n == 0 {
                    ready.push(to);
                }
            }
        }
    }
    (!incoming.is_empty()).then(|| incoming.into_keys().collect())
}
