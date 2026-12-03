//! Rendering templates and command lines: references filled in from the run's inputs and
//! context, values written as text the same way the Python API writes literals.
//!
//! A shell command takes no references (decision 99): a value in shell source can run as code
//! whatever the quoting, so values reach a shell program as arguments or environment variables.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use jiff::civil::Time;
use jiff::fmt::temporal::Pieces;
use jiff::tz::TimeZone;
use schedr_model::{
    CommandLine, DagCtxField, PathElem, Reference, SecretName, Template, TemplatePart,
};
use serde_json::{Value, json};

#[cfg(test)]
mod tests;

/// The program that runs shell commands.
pub const SHELL: &str = "/bin/sh";

/// Why a template can't be rendered.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RenderError {
    /// The task's inputs don't include an upstream output it references.
    #[error("the output of `{0}` isn't among the task's inputs")]
    MissingInput(String),
    /// A path doesn't exist in the upstream output.
    #[error("`{0}` doesn't exist in the upstream output")]
    MissingPath(String),
    /// The referenced stream was truncated; partial data is never used silently.
    #[error("`{0}` was truncated (over the output size limit); read the whole ProcessResult")]
    Truncated(String),
    /// A value that can't be written as text (None, a list, an object).
    #[error("`{reference}` is {kind}, which can't be rendered into text")]
    NotRenderable {
        /// The reference.
        reference: String,
        /// What the value is.
        kind: &'static str,
    },
    /// A format spec that doesn't fit the value.
    #[error("`{reference}`: the format spec `:{spec}` doesn't apply: {reason}")]
    BadFormat {
        /// The reference.
        reference: String,
        /// The spec.
        spec: String,
        /// Why.
        reason: String,
    },
    /// A secret that wasn't fetched for the attempt.
    #[error("`{0}` wasn't fetched for this attempt")]
    MissingSecret(String),
    /// A shell command with a reference: refused, as the master and the Python API refuse it.
    #[error(
        "`{0}` in a shell command: the shell would read the value as code (pass values as \
         arguments or in `env`)"
    )]
    ShellPlaceholder(String),
}

/// What references are filled in from.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RenderContext {
    /// The run's context fields, as stored JSON (`planned_for` / `since` tagged).
    pub dag_ctx: BTreeMap<DagCtxField, Value>,
    /// The run's parameters, as stored JSON (decision 138); `{}` when the DAG takes none.
    pub params: Value,
    /// The upstream outputs the task uses, by task ID, as stored JSON.
    pub inputs: BTreeMap<String, Value>,
    /// The outcomes of the upstream tasks it uses, by task ID, as JSON strings; `null` for one
    /// that was skipped (each of its edges counts as not taken). A task missing here is
    /// neither: its reference fails as a missing input.
    pub outcomes: BTreeMap<String, Value>,
    /// The secrets fetched for the attempt, by name: a key's value as a string, a whole
    /// secret as an object of key to value.
    pub secrets: BTreeMap<SecretName, Value>,
}

/// What a reference stands for when its edge wasn't taken (the data rule: `None`).
static NOT_TAKEN: Value = Value::Null;

impl RenderContext {
    /// A context with the run's fields; `planned_for` and `since` are RFC 3339 instants.
    #[must_use]
    pub fn new(dag_id: &str, run_id: &str, run_kind: &str, planned_for: &str, since: &str) -> Self {
        Self {
            dag_ctx: BTreeMap::from([
                (DagCtxField::DagId, json!(dag_id)),
                (DagCtxField::RunId, json!(run_id)),
                (DagCtxField::RunKind, json!(run_kind)),
                (DagCtxField::PlannedFor, json!({"$datetime": planned_for})),
                (DagCtxField::Since, json!({"$datetime": since})),
            ]),
            params: json!({}),
            inputs: BTreeMap::new(),
            outcomes: BTreeMap::new(),
            secrets: BTreeMap::new(),
        }
    }

    /// With the event that started the run, for those of its tasks that read `dag_ctx.event`.
    #[must_use]
    pub fn with_event(mut self, event: &schedr_model::RunEvent, planned_for: &str) -> Self {
        let at = event
            .at
            .map_or_else(|| planned_for.to_owned(), |at| at.to_string());
        self.dag_ctx.insert(DagCtxField::EventKey, json!(event.key));
        self.dag_ctx
            .insert(DagCtxField::EventData, event.data.clone());
        self.dag_ctx
            .insert(DagCtxField::EventAt, json!({"$datetime": at}));
        for field in [
            DagCtxField::EventName,
            DagCtxField::EventFederation,
            DagCtxField::EventSender,
            DagCtxField::EventLocal,
            DagCtxField::EventVerified,
            DagCtxField::EventOwn,
        ] {
            if let Some(value) = event.origin_field(field) {
                self.dag_ctx.insert(field, value);
            }
        }
        self
    }
}

/// A reference as written in the DAG file, for messages (`extract.rows[0]`).
#[must_use]
pub fn reference_label(reference: &Reference) -> String {
    match reference {
        Reference::DagCtx {
            field: DagCtxField::DagId,
        } => "dag_ctx.dag_id".to_owned(),
        Reference::DagCtx { field } if field.is_event() => {
            let name = serde_json::to_value(field).unwrap_or_default();
            let name = name
                .as_str()
                .unwrap_or_default()
                .trim_start_matches("event_");
            format!("dag_ctx.event.{name}")
        }
        Reference::DagCtx { field } => {
            let name = serde_json::to_value(field).unwrap_or_default();
            let name = name.as_str().unwrap_or_default().trim_start_matches("run_");
            format!("dag_ctx.run.{name}")
        }
        Reference::Outcome { task } => format!("{task}.outcome"),
        Reference::Param { path } => with_path("dag_ctx.params".to_owned(), path),
        Reference::Output { task, path, .. } => with_path(task.to_string(), path),
        Reference::Secret(name) => name.to_string(),
    }
}

/// `label` followed by a path as written in Python (`.rows[0]`).
fn with_path(mut label: String, path: &[PathElem]) -> String {
    for step in path {
        match step {
            PathElem::Field(name) => {
                let _ = write!(label, ".{name}");
            }
            PathElem::Index(i) => {
                let _ = write!(label, "[{i}]");
            }
        }
    }
    label
}

/// The stored value a reference stands for.
///
/// # Errors
///
/// Returns a [`RenderError`] for a missing input or path, or a truncated stream.
pub fn resolve<'a>(
    reference: &Reference,
    ctx: &'a RenderContext,
) -> Result<&'a Value, RenderError> {
    match reference {
        Reference::DagCtx { field } => ctx
            .dag_ctx
            .get(field)
            .ok_or_else(|| RenderError::MissingInput(reference_label(reference))),
        Reference::Param { path } => follow(&ctx.params, path, reference),
        Reference::Secret(name) => ctx
            .secrets
            .get(name)
            .ok_or_else(|| RenderError::MissingSecret(name.to_string())),
        Reference::Outcome { task } => match ctx.outcomes.get(task.as_str()) {
            Some(Value::Null) => Ok(&NOT_TAKEN),
            Some(outcome) => Ok(outcome),
            None => Err(RenderError::MissingInput(reference_label(reference))),
        },
        Reference::Output { task, path, on } => {
            match ctx.outcomes.get(task.as_str()) {
                // Skipped: every edge from it counts as not taken.
                Some(Value::Null) => return Ok(&NOT_TAKEN),
                Some(Value::String(outcome)) if !on.is_empty() && !on.contains(outcome) => {
                    return Ok(&NOT_TAKEN);
                }
                _ => {}
            }
            let value = ctx
                .inputs
                .get(task.as_str())
                .ok_or_else(|| RenderError::MissingInput(task.to_string()))?;
            follow(value, path, reference)
        }
    }
}

/// The part of a stored value at `path` (`reference`'s, for messages).
fn follow<'a>(
    mut value: &'a Value,
    path: &[PathElem],
    reference: &Reference,
) -> Result<&'a Value, RenderError> {
    for step in path {
        let missing = || RenderError::MissingPath(reference_label(reference));
        value = match step {
            PathElem::Field(name) => {
                let mut object = value.as_object().ok_or_else(missing)?;
                // A dict shaped like a tag is stored escaped (B66).
                if object.len() == 1
                    && let Some(Value::Object(inner)) = object.get("$dict")
                {
                    object = inner;
                }
                if is_process_result(object)
                    && object.get(&format!("{name}_truncated")) == Some(&Value::Bool(true))
                {
                    return Err(RenderError::Truncated(reference_label(reference)));
                }
                object.get(name).ok_or_else(missing)?
            }
            PathElem::Index(i) => {
                let items = value
                    .get("$tuple")
                    .unwrap_or(value)
                    .as_array()
                    .ok_or_else(missing)?;
                usize::try_from(*i)
                    .ok()
                    .and_then(|i| items.get(i))
                    .ok_or_else(missing)?
            }
        };
    }
    Ok(value)
}

/// Whether `object` is a stored `ProcessResult`: only its streams are ever truncated, a
/// user's `<field>_truncated` is data (B75).
fn is_process_result(object: &serde_json::Map<String, Value>) -> bool {
    const FIELDS: [&str; 5] = [
        "stdout",
        "stderr",
        "exit_code",
        "stdout_truncated",
        "stderr_truncated",
    ];
    object.len() == FIELDS.len() && FIELDS.iter().all(|f| object.contains_key(*f))
}

/// A float written like Python's `str()` (`1.0`, `1.5`, `1e+20`, `1e-05`).
#[must_use]
pub fn python_float(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_owned();
    }
    if value.is_infinite() {
        return if value > 0.0 {
            "inf".to_owned()
        } else {
            "-inf".to_owned()
        };
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    if (-4..16).contains(&exponent) {
        let text = format!("{value}");
        if text.contains('.') {
            text
        } else {
            format!("{text}.0")
        }
    } else {
        let sign = if exponent < 0 { '-' } else { '+' };
        format!("{mantissa}e{sign}{:02}", exponent.abs())
    }
}

fn kind_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "None",
        Value::Array(_) => "a list",
        Value::Object(_) => "an object",
        _ => "a value",
    }
}

/// A date-time or date from its stored text, in its own offset (midnight for a date).
fn zoned(text: &str, is_date: bool) -> Option<jiff::Zoned> {
    let pieces = Pieces::parse(text).ok()?;
    let offset = if is_date {
        jiff::tz::Offset::UTC
    } else {
        pieces.offset()?.to_numeric_offset()
    };
    let datetime = pieces
        .date()
        .to_datetime(pieces.time().unwrap_or(Time::midnight()));
    TimeZone::fixed(offset).to_zoned(datetime).ok()
}

/// A stored value as text.
///
/// # Errors
///
/// Returns [`RenderError::NotRenderable`] for None, lists and objects, or
/// [`RenderError::BadFormat`] for a spec that doesn't fit (strftime only on dates and times).
pub fn to_text(value: &Value, spec: Option<&str>, label: &str) -> Result<String, RenderError> {
    let spec = spec.filter(|s| !s.is_empty());
    let bad = |reason: &str| RenderError::BadFormat {
        reference: label.to_owned(),
        spec: spec.unwrap_or_default().to_owned(),
        reason: reason.to_owned(),
    };
    if let Some(object) = value.as_object()
        && object.len() == 1
    {
        if let Some(Value::String(text)) = object.get("$datetime").or_else(|| object.get("$date")) {
            let is_date = object.contains_key("$date");
            return match spec {
                None => Ok(text.clone()),
                Some(pattern) => {
                    let moment =
                        zoned(text, is_date).ok_or_else(|| bad("the stored date is invalid"))?;
                    jiff::fmt::strtime::format(pattern, &moment).map_err(|e| bad(&e.to_string()))
                }
            };
        }
        // As i64 or u64: Python stores up to 2**64 - 1 microseconds (B77).
        let micros = object.get("$timedelta").and_then(|v| {
            v.as_i64()
                .map(i128::from)
                .or_else(|| v.as_u64().map(i128::from))
        });
        if let Some(micros) = micros {
            if spec.is_some() {
                return Err(bad("durations are written as seconds"));
            }
            let (seconds, rest) = (micros / 1_000_000, micros % 1_000_000);
            return Ok(if rest == 0 {
                seconds.to_string()
            } else {
                #[expect(
                    clippy::cast_precision_loss,
                    reason = "a duration's seconds as a float"
                )]
                python_float(micros as f64 / 1_000_000.0)
            });
        }
    }
    if spec.is_some() {
        return Err(bad("only dates and times take a format spec"));
    }
    match value {
        Value::String(text) => Ok(text.clone()),
        Value::Bool(true) => Ok("True".to_owned()),
        Value::Bool(false) => Ok("False".to_owned()),
        Value::Number(n) if n.is_f64() => Ok(python_float(n.as_f64().unwrap_or_default())),
        Value::Number(n) => Ok(n.to_string()),
        _ => Err(RenderError::NotRenderable {
            reference: label.to_owned(),
            kind: kind_of(value),
        }),
    }
}

/// Renders a template, each reference written as text.
///
/// # Errors
///
/// Returns a [`RenderError`] if a reference can't be resolved or written as text.
pub fn render(template: &Template, ctx: &RenderContext) -> Result<String, RenderError> {
    let mut out = String::new();
    for part in &template.0 {
        match part {
            TemplatePart::Text(text) => out.push_str(text),
            TemplatePart::Ref(r) => {
                let label = reference_label(&r.reference);
                let text = to_text(resolve(&r.reference, ctx)?, r.format.as_deref(), &label)?;
                match r.encode {
                    Some(encoding) => out.push_str(&encoding.apply(&text)),
                    None => out.push_str(&text),
                }
            }
        }
    }
    Ok(out)
}

/// A value's stored JSON, its references and templates filled in: what a connection's
/// parameter gets (decision 174), decoded by its type where it is used. A dict that would
/// read as a tag is escaped, as the Python codec stores it (B66).
///
/// # Errors
///
/// Returns a [`RenderError`] if a reference can't be resolved or a template rendered.
pub fn resolve_value(
    value: &schedr_model::Value,
    ctx: &RenderContext,
) -> Result<Value, RenderError> {
    use schedr_model::Value as Stored;
    Ok(match value {
        Stored::Literal(literal) => literal.clone(),
        Stored::Ref(reference) => match resolve(reference, ctx)? {
            // A whole secret, keys to values: a plain dict.
            Value::Object(keys) if matches!(reference, Reference::Secret(_)) => {
                schedr_model::params::escaped(keys.clone())
            }
            resolved => resolved.clone(),
        },
        Stored::Template(template) => Value::String(render(template, ctx)?),
        Stored::List(items) => Value::Array(
            items
                .iter()
                .map(|item| resolve_value(item, ctx))
                .collect::<Result<_, _>>()?,
        ),
        Stored::Map(entries) => schedr_model::params::escaped(
            entries
                .iter()
                .map(|(key, item)| Ok((key.clone(), resolve_value(item, ctx)?)))
                .collect::<Result<_, RenderError>>()?,
        ),
    })
}

/// The program and arguments of a command line.
///
/// A shell command runs as `/bin/sh -c <text>`; an argument list renders each element, the
/// first being the program.
///
/// # Errors
///
/// Returns a [`RenderError`] if a template can't be rendered, or for a shell command with a
/// reference.
pub fn command_line(
    command: &CommandLine,
    ctx: &RenderContext,
) -> Result<(String, Vec<String>), RenderError> {
    match command {
        CommandLine::Shell(template) => {
            if let Some(TemplatePart::Ref(r)) = template
                .0
                .iter()
                .find(|p| matches!(p, TemplatePart::Ref(_)))
            {
                return Err(RenderError::ShellPlaceholder(reference_label(&r.reference)));
            }
            Ok((
                SHELL.to_owned(),
                vec!["-c".to_owned(), render(template, ctx)?],
            ))
        }
        CommandLine::Argv(templates) => {
            let mut args = templates
                .iter()
                .map(|t| render(t, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            let program = if args.is_empty() {
                String::new()
            } else {
                args.remove(0)
            };
            Ok((program, args))
        }
    }
}
