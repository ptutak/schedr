//! Parcels' checks: depots and their readers, reply boxes, Parcel steps and nodes, read rules
//! against the depots declared.

use super::{
    BTreeMap, BTreeSet, Dag, Declarations, ParsedFile, TaskKind, event_key_problem,
    not_for_the_master, reader_reference_problems,
};
use schedr_model::DagId;

/// What is wrong with a DAG's Parcels (decision 549), as its parse is checked (agy's review of
/// M5.5d2: Python checks these at definition; a parse is refused on them too): a trigger
/// function reading a depot (DN114: a call is neither a step nor a run, so nothing would settle
/// its Parcel); a reader no declaration gives, or read by two uses (`parcels/depots/one-reader`),
/// or taking no Parcel or past the most; a `settled_by` step that isn't after its reader
/// (`parcels/depots/settled-by`); the trigger's key or `in_reply_to` not a literal (no run exists
/// yet to read one); an `in_reply_to` that isn't a Parcel ID; a zero `max_wait`; a mapped
/// Parcels step; `parcels=` on what isn't a Python task.
pub(super) fn parcels_problems(dag: &Dag) -> Vec<String> {
    use schedr_model::parcels::ReaderRef;
    let mut problems = Vec::new();
    if let schedr_model::Trigger::Event { task, .. } = &dag.trigger
        && matches!(&task.kind, TaskKind::Sensor { wait_for: Some(w), .. } if w.parcels.is_some())
    {
        problems.push(
            "a trigger function's `wait_for=` doesn't read a depot: give the DAG \
             `trigger=depot.parcels(...)`, a run per Parcel, and filter in its first step"
                .to_owned(),
        );
    }
    let mut names = BTreeSet::new();
    for depot in dag.depots.iter().filter(|d| d.reader.senders.is_empty()) {
        problems.push(format!(
            "depot `{}`'s reader accepts no sender: name them, `*/*` for any",
            depot.name
        ));
    }
    for depot in &dag.depots {
        if !names.insert(depot.name.as_str()) {
            problems.push(format!(
                "depot `{}` has two readers: a DAG reads a depot through one",
                depot.name
            ));
        }
    }
    problems.extend(reply_box_problems(dag));
    // Each use of a reader: what it reads, who, and its step (`None`: the trigger).
    let mut uses: Vec<(&ReaderRef, String, Option<&schedr_model::TaskId>)> = Vec::new();
    let trigger_ref;
    if let schedr_model::Trigger::Parcels { depot } = &dag.trigger {
        trigger_ref = ReaderRef::Depot(depot.clone());
        uses.push((&trigger_ref, "the trigger".to_owned(), None));
    }
    for task in &dag.tasks {
        let reads = match &task.kind {
            TaskKind::WaitForParcels { reader, .. } => Some(reader),
            TaskKind::Sensor {
                wait_for: Some(w), ..
            } => w.parcels.as_ref(),
            _ => None,
        };
        let parcels = task.parcels.as_ref().map(|p| &p.reader);
        for reader in reads.into_iter().chain(parcels) {
            uses.push((reader, format!("task `{}`", task.id), Some(&task.id)));
        }
    }
    let mut seen: BTreeMap<String, &str> = BTreeMap::new();
    for (reader, who, step) in &uses {
        let (shown, spec) = match reader {
            ReaderRef::Depot(depot) => (
                format!("depot `{depot}`"),
                dag.depots
                    .iter()
                    .find(|d| &d.name == depot)
                    .map(|d| &d.reader),
            ),
            ReaderRef::Replies(task) => (
                format!("the replies to `{task}`"),
                dag.replies
                    .iter()
                    .find(|r| &r.parcel == task)
                    .map(|r| &r.reader),
            ),
        };
        if let Some(first) = seen.insert(shown.clone(), who) {
            problems.push(format!(
                "{shown} is read by {first} and by {who}: a DAG reads it through one reader"
            ));
        }
        let Some(spec) = spec else {
            problems.push(format!(
                "{who} reads {shown}, which the DAG doesn't declare"
            ));
            continue;
        };
        problems.extend(use_problems(dag, reader, who, *step, spec));
        let how = step.map_or(ReaderUse::Trigger, ReaderUse::Step);
        problems.extend(reader_spec_problems(dag, who, how, spec));
        problems.extend(reader_reference_problems(dag, who, spec));
    }
    // A reader declared but read by no step is still stored (`depot_readers`): checked alone.
    let unused = dag
        .depots
        .iter()
        .map(|d| (format!("depot `{}`", d.name), &d.reader))
        .chain(
            dag.replies
                .iter()
                .map(|r| (format!("the replies to `{}`", r.parcel), &r.reader)),
        );
    for (shown, spec) in unused {
        if !seen.contains_key(&shown) {
            let who = format!("{shown}'s reader");
            problems.extend(reader_spec_problems(dag, &who, ReaderUse::Unused, spec));
        }
    }
    problems.extend(parcel_step_problems(dag));
    problems
}

/// Who uses a reader, for its checks.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReaderUse<'a> {
    /// The DAG's trigger: no run exists yet to read a reference for.
    Trigger,
    /// A step, its values read for its run.
    Step(&'a schedr_model::TaskId),
    /// No one: declared, its values checked alone.
    Unused,
}

/// What a step's use of a reader can't be: a reply box read before its Parcel is sent, a
/// sensor (handed one Parcel a call) reading `all`.
pub(super) fn use_problems(
    dag: &Dag,
    reader: &schedr_model::parcels::ReaderRef,
    who: &str,
    step: Option<&schedr_model::TaskId>,
    spec: &schedr_model::parcels::Reader,
) -> Vec<String> {
    use schedr_model::parcels::ReaderRef;
    let mut problems = Vec::new();
    if let (ReaderRef::Replies(sent), Some(from)) = (reader, step)
        && !is_after(dag, sent, from)
    {
        problems.push(format!(
            "{who} reads the replies to `{sent}`, which doesn't come before it"
        ));
    }
    if spec.all
        && let Some(from) = step
        && matches!(
            dag.task(from).map(|t| &t.kind),
            Some(TaskKind::Sensor { .. })
        )
    {
        problems.push(format!(
            "{who}: a sensor is handed one Parcel a call; its reader can't read `all`"
        ));
    }
    problems
}

/// A DAG's reply boxes: one reader each, each of a `Parcel` node of the DAG.
pub(super) fn reply_box_problems(dag: &Dag) -> Vec<String> {
    let mut problems = Vec::new();
    let mut boxes = BTreeSet::new();
    for replies in &dag.replies {
        if !boxes.insert(replies.parcel.as_str()) {
            problems.push(format!(
                "the replies to `{}` have two readers: a DAG reads them through one",
                replies.parcel
            ));
        }
        if !matches!(
            dag.task(&replies.parcel).map(|t| &t.kind),
            Some(TaskKind::Parcel { .. })
        ) {
            problems.push(format!(
                "a reader of the replies to `{}`: no `Parcel` node of the DAG is named so",
                replies.parcel
            ));
        }
    }
    problems
}

/// What is wrong with the settings of a reader `who` uses as `used` says.
pub(super) fn reader_spec_problems(
    dag: &Dag,
    who: &str,
    used: ReaderUse<'_>,
    spec: &schedr_model::parcels::Reader,
) -> Vec<String> {
    use schedr_model::value::Value;
    let mut problems = Vec::new();
    if spec.most == 0 || spec.most > schedr_model::parcels::READER_MOST {
        problems.push(format!(
            "{who}: its reader's `most` is {}, from 1 to {}",
            spec.most,
            schedr_model::parcels::READER_MOST
        ));
    }
    if let Some(settling) = &spec.settled_by {
        let after = match used {
            ReaderUse::Step(from) => is_after(dag, from, settling),
            ReaderUse::Trigger | ReaderUse::Unused => dag.task(settling).is_some(),
        };
        if !after {
            problems.push(format!(
                "{who}: `settled_by={settling}` names no step after its reader"
            ));
        }
    }
    for (name, value) in [("key", &spec.key), ("in_reply_to", &spec.in_reply_to)] {
        match value {
            Some(Value::Literal(serde_json::Value::String(text))) => {
                // As the run reads it (agy's third review of M5.5d2: an empty key failed
                // every run); a trigger's as any (its review of M5.5d1 and d3: it matched none).
                if text.is_empty() {
                    problems.push(format!("{who}: its reader's `{name}` can't be empty"));
                } else if name == "key"
                    && let Err(why) = schedr_model::trigger::check_event_key(text)
                {
                    problems.push(format!("{who}: its reader's `key`: {why}"));
                }
                if name == "in_reply_to" && schedr_db::canonical_uuid(text).is_none() {
                    problems.push(format!(
                        "{who}: its reader's `in_reply_to` `{text}` isn't a Parcel ID (a UUID)"
                    ));
                }
            }
            Some(_) if used == ReaderUse::Trigger => problems.push(format!(
                "{who}: its reader's `{name}` is a string: no run exists yet to read a \
                 reference for"
            )),
            // Read for the run as a wait's event key is (agy's second review of M5.5d2); an
            // output from a task before its step (agy's third review: one that isn't failed
            // every run).
            Some(value) => {
                if let Some(why) = event_key_problem(value) {
                    problems.push(format!("{who}: its reader's `{name}` {why}"));
                }
                if let Value::Ref(schedr_model::value::Reference::Output { task: up, .. }) = value {
                    let before = match used {
                        ReaderUse::Step(from) => is_after(dag, up, from),
                        ReaderUse::Trigger | ReaderUse::Unused => false,
                    };
                    if !before {
                        problems.push(format!(
                            "{who}: its reader's `{name}` reads `{up}`'s output, which doesn't \
                             come before the step reading it"
                        ));
                    }
                }
            }
            None => {}
        }
    }
    problems
}

/// What is wrong with a DAG's Parcels steps: a zero `max_wait`, a mapped one, `parcels=` on what
/// isn't a Python task.
pub(super) fn parcel_step_problems(dag: &Dag) -> Vec<String> {
    let mut problems = Vec::new();
    for task in &dag.tasks {
        let waits = match &task.kind {
            TaskKind::WaitForParcels { max_wait_ms, .. } | TaskKind::Parcel { max_wait_ms, .. } => {
                Some(*max_wait_ms)
            }
            _ => task.parcels.as_ref().map(|p| p.max_wait_ms),
        };
        let Some(waits) = waits else {
            continue;
        };
        if waits == Some(0) {
            problems.push(format!("task `{}`: `max_wait` is more than zero", task.id));
        }
        if task.expand.is_some() {
            problems.push(format!(
                "task `{}`: a Parcels step can't be mapped for now",
                task.id
            ));
        }
        if task.parcels.is_some()
            && !matches!(task.kind, TaskKind::Python { .. } | TaskKind::Script { .. })
        {
            problems.push(format!(
                "task `{}`: `parcels=` is a Python task's (`@task(parcels=...)`) or a script's \
                 (`ScriptOperator(parcels=...)`, read by `schedr-ctx parcels list`)",
                task.id
            ));
        }
        if let TaskKind::Parcel {
            address,
            data,
            key,
            in_reply_to,
            annotations,
            ..
        } = &task.kind
        {
            problems.extend(annotation_problems(&task.id, annotations));
            problems.extend(parcel_node_problems(
                &task.id,
                address,
                data,
                key.as_ref(),
                in_reply_to.as_ref(),
            ));
        }
    }
    problems
}

/// What a `Parcel` node's annotations can't be (decision 556): over a limit, or what the master
/// doesn't read, as its data.
fn annotation_problems(
    id: &schedr_model::TaskId,
    annotations: &std::collections::BTreeMap<String, schedr_model::value::Value>,
) -> Vec<String> {
    use schedr_model::annotations::{check_count, check_key, check_value};
    use schedr_model::value::Value;
    let checked = |key: &str, value: &Value| {
        check_key(key)?;
        if let Some(what) = not_for_the_master(value) {
            return Err(format!(
                "annotation `{key}` can't be {what}: the master sends it, stored and shown"
            ));
        }
        match value {
            Value::Literal(serde_json::Value::String(text)) => check_value(key, text),
            Value::Ref(_) => Ok(()),
            _ => Err(format!(
                "annotation `{key}`: a string or a reference to one"
            )),
        }
    };
    let each = annotations
        .iter()
        .filter_map(|(key, value)| checked(key, value).err());
    check_count(annotations.len())
        .err()
        .into_iter()
        .chain(each)
        .map(|why| format!("task `{id}`: {why}"))
        .collect()
}

/// What a `Parcel` node's values can't be: what the master doesn't read (a secret, a template:
/// a Parcel is stored and shown), a key that isn't a string, an `in_reply_to` that isn't a
/// Parcel ID (agy's second review of M5.5d2).
pub(super) fn parcel_node_problems(
    id: &schedr_model::TaskId,
    address: &schedr_model::parcels::ParcelAddress,
    data: &schedr_model::value::Value,
    key: Option<&schedr_model::value::Value>,
    in_reply_to: Option<&schedr_model::value::Value>,
) -> Vec<String> {
    use schedr_model::parcels::{ParcelAddress, ParcelTo};
    use schedr_model::value::Value;
    let mut problems = Vec::new();
    let address_value = match address {
        ParcelAddress::To {
            to: ParcelTo::Value(value),
            ..
        }
        | ParcelAddress::ReplyTo(value) => Some(value),
        ParcelAddress::To { .. } => None,
    };
    let values = [
        ("its address", address_value),
        ("its data", Some(data)),
        ("its key", key),
        ("its `in_reply_to`", in_reply_to),
    ];
    for (name, value) in values {
        if let Some(what) = value.and_then(not_for_the_master) {
            problems.push(format!(
                "task `{id}`: {name} can't be {what}: the master sends it, stored and shown"
            ));
        }
    }
    if let Some(Value::Literal(literal)) = key {
        match literal.as_str() {
            None => problems.push(format!("task `{id}`: its key is a string, got {literal}")),
            // As a Parcel's key, refused at parse rather than when the node runs (agy's second
            // review of M5.5d1 and d3).
            Some(text) => {
                if let Err(why) = schedr_model::trigger::check_event_key(text) {
                    problems.push(format!("task `{id}`: its key: {why}"));
                }
            }
        }
    }
    // A reply's `in_reply_to` is the Parcel it answers: one given beside it was dropped (agy's
    // review of M5.5d1 and d3).
    if matches!(address, ParcelAddress::ReplyTo(_)) && in_reply_to.is_some() {
        problems.push(format!(
            "task `{id}`: a reply's `in_reply_to` is its `reply_to`: give only that"
        ));
    }
    if let Some(Value::Literal(literal)) = in_reply_to
        && literal
            .as_str()
            .is_none_or(|text| schedr_db::canonical_uuid(text).is_none())
    {
        problems.push(format!(
            "task `{id}`: its `in_reply_to` {literal} isn't a Parcel ID (a UUID)"
        ));
    }
    problems
}

/// Whether `to` comes after `from` in `dag`'s graph, through any edges.
pub(super) fn is_after(dag: &Dag, from: &schedr_model::TaskId, to: &schedr_model::TaskId) -> bool {
    let mut seen = BTreeSet::new();
    let mut next = vec![from];
    while let Some(at) = next.pop() {
        for down in dag.downstream_of(at) {
            if down == to {
                return true;
            }
            if seen.insert(down) {
                next.push(down);
            }
        }
    }
    false
}

/// The read rules of each depot the files' DAGs read, with where each is declared.
pub(super) fn depots_declared(files: &[ParsedFile]) -> Declarations {
    let mut declared = Declarations::new();
    for dag in files.iter().flat_map(|f| &f.dags) {
        for depot in &dag.depots {
            add_declaration(&mut declared, &dag.id, depot);
        }
    }
    declared
}

/// Adds `depot`'s read rule, as `dag` declares it, to `declared`.
pub(super) fn add_declaration(
    declared: &mut Declarations,
    dag: &DagId,
    depot: &schedr_model::parcels::DagDepot,
) {
    let place = format!(
        "DAG `{dag}` ({}:{})",
        depot.declared.file, depot.declared.line
    );
    let read = serde_json::to_value(depot.read_by)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default();
    declared
        .entry(depot.name.as_str().to_owned())
        .or_default()
        .insert((read, place));
}

/// `dag`'s depots declared with another read rule elsewhere in its parse (decision note 121: a
/// depot is one, whatever declares it, read one way), naming each rule and where.
pub(super) fn read_rule_problems(dag: &Dag, declared: &Declarations) -> Vec<String> {
    let mut problems = Vec::new();
    for depot in &dag.depots {
        let Some(rules) = declared.get(depot.name.as_str()) else {
            continue;
        };
        let distinct: BTreeSet<&str> = rules.iter().map(|(read, _)| read.as_str()).collect();
        if distinct.len() > 1 {
            let shown: Vec<String> = rules
                .iter()
                .map(|(read, place)| format!("read={read} by {place}"))
                .collect();
            problems.push(format!(
                "depot `{}` is declared with different read rules: {}; a depot is one in a \
                 deployment, read one way: declare it alike everywhere (one declaration imported \
                 where it is read is easiest)",
                depot.name,
                shown.join(", ")
            ));
        }
    }
    problems
}

/// A DAG's Parcel problems the deployment shows: a contact `[parcels.contacts]` doesn't name.
pub(super) fn parcel_parse_problems(dag: &Dag, contacts: Option<&BTreeSet<String>>) -> Vec<String> {
    let mut problems = Vec::new();
    if let Some(contacts) = contacts {
        for task in &dag.tasks {
            if let TaskKind::Parcel {
                address:
                    schedr_model::parcels::ParcelAddress::To {
                        to: schedr_model::parcels::ParcelTo::Contact(name),
                        ..
                    },
                ..
            } = &task.kind
                && !contacts.contains(name)
            {
                problems.push(format!(
                    "task `{}`: `to=Contact({name:?})`, which `[parcels.contacts]` doesn't name: \
                     add `{name} = \"federation/sender\"` there",
                    task.id
                ));
            }
        }
    }
    problems
}
