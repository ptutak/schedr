//! The in-task CLI: `schedr task-ctx` and `schedr dag-ctx`, a command task's processes reading
//! the run's parameters and information from the agent, and reporting to it, over the task's
//! context channel (decisions 143-147, see `schedr_model::ctx`). Shared by `schedr` and the small
//! `schedr-ctx` program, which starts in a fraction of `schedr`'s time (M5.3c: 2.9 ms against
//! 10.5 ms).

pub mod cli;

/// This crate's version, the same as `schedr`'s (one workspace): what the agent's channel is
/// told the CLI is.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The process's environment as text (agy's review of M5.3c): a variable whose name or value
/// isn't UTF-8 is left out, never a panic; the in-task CLI reads only its own variables.
#[must_use]
pub fn env_from(
    vars: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> BTreeMap<String, String> {
    vars.into_iter()
        .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
        .collect()
}

/// Exit code for wrong usage (unknown command, bad arguments), as `schedr`'s.
pub const EXIT_USAGE: u8 = 2;

/// `schedr-ctx`: `schedr task-ctx`'s commands, the same arguments, output and exit codes.
#[derive(Debug, clap::Parser)]
#[command(
    name = "schedr-ctx",
    version,
    about = "Inside a running task: `schedr task-ctx`'s commands, started in a fraction of its time"
)]
struct Small {
    #[command(subcommand)]
    command: cli::TaskCtxCommand,
}

/// The small `schedr-ctx` program (M5.3c): `args` parsed as `schedr task-ctx`'s, run with the
/// task's environment `env`; its exit code. Help and the version on `out`, errors on `err` as
/// `schedr` prints them (`error: ...`, 1; wrong usage 2).
pub fn run(
    args: impl IntoIterator<Item = std::ffi::OsString>,
    env: &BTreeMap<String, String>,
    out: &mut impl Write,
    err: &mut impl Write,
) -> u8 {
    use clap::Parser as _;
    match Small::try_parse_from(args) {
        Ok(small) => match run_task_ctx(&small.command, env, VERSION, (&mut *out, &mut *err)) {
            Ok(()) => 0,
            Err(message) => {
                // The one message naming the program: this one's (decision 532's edge case).
                let message = message.replacen(
                    "`schedr task-ctx` must be run inside",
                    "`schedr-ctx` must be run inside",
                    1,
                );
                let _ = writeln!(err, "error: {message}");
                1
            }
        },
        Err(error) => {
            // Plain text, as `schedr`'s (agy's review of M5.3c: no terminal codes in a log).
            let shown = error.to_string();
            let _ = if error.use_stderr() {
                err.write_all(shown.as_bytes())
            } else {
                out.write_all(shown.as_bytes())
            };
            u8::try_from(error.exit_code()).unwrap_or(EXIT_USAGE)
        }
    }
}

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{self, IoSlice, Read, Write};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags};
use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags};
use schedr_fd::{Inherited, inherited_datagram};
use schedr_model::ctx::{CTX_FD_ENV, CTX_PROTOCOL, CtxAnswer, CtxRequest, MAX_CTX_MESSAGE_SIZE};
use serde_json::Value;

use schedr_model::SecretName;
use schedr_model::runner::CleanupHandle;

use crate::cli::{
    CleanupCommand, ConnectionArgs, DagCtxCommand, ExtensionCtxCommand, GetCommand,
    ResourceCommand, SecretCommand, TaskCtxCommand, TaskEventsCommand, TaskMessagesCommand,
    TaskParcelsCommand,
};

#[cfg(test)]
mod tests;

/// How long the agent has to answer.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

/// Runs a `schedr dag-ctx` command; the error is the message for stderr.
///
/// # Errors
///
/// Outside a task, when the channel is gone, or when the agent refuses the call or the field
/// asked for isn't there.
pub fn run_dag_ctx(
    command: &DagCtxCommand,
    env: &BTreeMap<String, String>,
    version: &str,
    out: &mut impl Write,
) -> Result<(), String> {
    let (request, GetCommand::Get { field }) = match command {
        DagCtxCommand::Params { command } => (CtxRequest::ParamsGet, command),
        DagCtxCommand::Run { command } => (CtxRequest::RunGet, command),
    };
    let mut stream = connect(env, Ctx::Dag)?;
    let answer = call(&mut stream, version, &request)?;
    let values = values(answer)?;
    let text = printed(&values, field.field.as_deref())?;
    out.write_all(text.as_bytes())
        .map_err(|e| format!("can't write output: {e}"))
}

/// `schedr task-ctx log`'s line (decision 514): its level checked, each `name=value` field a
/// JSON value when it reads as one, its text otherwise.
///
/// # Errors
///
/// An unknown level, or a field without `=`.
pub fn structured_line(
    message: &str,
    level: &str,
    fields: &[String],
    now: jiff::Timestamp,
) -> Result<String, String> {
    use schedr_model::log_line::{Level, LogLine};
    let level = Level::parse(level).ok_or_else(|| {
        format!("`--level {level}`: one of debug, info, warning, error and critical")
    })?;
    let mut line = LogLine::new(level, message);
    for field in fields {
        let (name, value) = field
            .split_once('=')
            .ok_or_else(|| format!("`--field {field}`: a field is `name=value`"))?;
        let value = serde_json::from_str(value)
            .unwrap_or_else(|_| serde_json::Value::String(value.to_owned()));
        line.fields.insert(name.to_owned(), value);
    }
    line.time = Some(now.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string());
    Ok(line.json())
}

/// Runs a `schedr task-ctx` command; the error is the message for stderr.
///
/// # Errors
///
/// As the command's own (`run_task_ctx_*`).
pub fn run_task_ctx(
    command: &TaskCtxCommand,
    env: &BTreeMap<String, String>,
    version: &str,
    (out, err): (&mut impl Write, &mut impl Write),
) -> Result<(), String> {
    match command {
        TaskCtxCommand::Secret { command } => run_task_ctx_secret(command, env, version, out),
        TaskCtxCommand::Connection(command) => run_task_ctx_connection(command, env, version, out),
        TaskCtxCommand::Cleanup { command } => run_task_ctx_cleanup(command, env, version, out),
        TaskCtxCommand::Resource { command } => run_task_ctx_resource(command, env, version, out),
        TaskCtxCommand::Api {
            method,
            path,
            data,
            idempotency_key,
        } => {
            let request = (
                method.as_str(),
                path.as_str(),
                data.as_deref(),
                idempotency_key.as_deref(),
            );
            run_task_ctx_api(request, env, version, (out, err))
        }
        TaskCtxCommand::Events { command } => {
            run_task_ctx_events(command, env, version, (out, err))
        }
        TaskCtxCommand::Messages { command } => {
            run_task_ctx_messages(command, env, version, (out, err))
        }
        TaskCtxCommand::Parcels { command } => {
            run_task_ctx_parcels(command, env, version, (out, err))
        }
        command @ (TaskCtxCommand::Status { .. }
        | TaskCtxCommand::Link { .. }
        | TaskCtxCommand::Extension { .. }) => run_task_ctx_report(command, env, version, out),
        TaskCtxCommand::Log {
            message,
            level,
            fields,
        } => {
            let line = structured_line(message, level, fields, jiff::Timestamp::now())?;
            writeln!(err, "{line}").map_err(|e| format!("can't write the line: {e}"))
        }
        TaskCtxCommand::Notify {
            channel,
            text,
            data,
        } => {
            let data = given_event_data(data.as_deref())
                .map_err(|why| why.replace("--event-data", "--data"))?;
            let request = CtxRequest::ApiCall {
                method: "POST".to_owned(),
                path: "/api/v1/notifications".to_owned(),
                body: Some(serde_json::json!({
                    "channel": channel,
                    "text": text,
                    "data": data.unwrap_or_default(),
                })),
                idempotency_key: None,
            };
            api_call(env, version, &request, err).map(|_| ())
        }
    }
}

/// Runs `schedr task-ctx status`, `link`, and `extension metric`, `extension stop-reason` and
/// `extension output set` (decision 519, DN27).
///
/// # Errors
///
/// Outside a task, on a value that doesn't read, or when the agent refuses it (its reason).
pub fn run_task_ctx_report(
    command: &TaskCtxCommand,
    env: &BTreeMap<String, String>,
    version: &str,
    out: &mut impl Write,
) -> Result<(), String> {
    match command {
        TaskCtxCommand::Status {
            phase,
            message,
            progress,
        } => {
            let progress = progress
                .as_deref()
                .map(|text| {
                    text.parse::<f64>()
                        .ok()
                        .filter(|p| p.is_finite())
                        .ok_or_else(|| format!("`--progress {text}` isn't a number"))
                })
                .transpose()?;
            let request = CtxRequest::StatusSet {
                phase: phase.clone(),
                message: message.clone(),
                progress,
            };
            report(env, version, &request)
        }
        TaskCtxCommand::Link { label, url } => {
            let request = CtxRequest::LinkSet {
                label: label.clone(),
                url: url.clone(),
            };
            report(env, version, &request)
        }
        TaskCtxCommand::Extension {
            command:
                ExtensionCtxCommand::Metric {
                    name,
                    value,
                    labels,
                },
        } => report(env, version, &metric_request(name, value, labels)?),
        TaskCtxCommand::Extension {
            command: ExtensionCtxCommand::Notify { event, text, data },
        } => {
            let data = given_event_data(data.as_deref())
                .map_err(|why| why.replace("--event-data", "--data"))?;
            let request = CtxRequest::ExtensionNotify {
                event: event.clone(),
                text: text.clone(),
                data,
            };
            report(env, version, &request)
        }
        TaskCtxCommand::Extension {
            command: ExtensionCtxCommand::Call { method, args },
        } => service_call(env, version, (method, args.as_deref()), out),
        TaskCtxCommand::Extension {
            command: ExtensionCtxCommand::StopReason { field },
        } => {
            let mut stream = connect(env, Ctx::Task)?;
            let value = match call(&mut stream, version, &CtxRequest::StopReasonGet)? {
                CtxAnswer::StopReason {
                    reason,
                    seconds_left,
                } => serde_json::json!({"reason": reason, "seconds_left": seconds_left}),
                CtxAnswer::Error { reason } | CtxAnswer::Refused { reason } => return Err(reason),
                _ => return Err("the agent answered with something else".to_owned()),
            };
            let text = printed(&value, field.field.as_deref())?;
            out.write_all(text.as_bytes())
                .map_err(|e| format!("can't write output: {e}"))
        }
        TaskCtxCommand::Extension {
            command:
                ExtensionCtxCommand::Output {
                    command: crate::cli::OutputCommand::Set { value },
                },
        } => {
            let text = match value.strip_prefix('@') {
                Some(path) => std::fs::read_to_string(path)
                    .map_err(|e| format!("can't read `{path}`: {e}"))?,
                None => value.clone(),
            };
            let value: Value =
                serde_json::from_str(&text).map_err(|e| format!("the output isn't JSON: {e}"))?;
            report(env, version, &CtxRequest::OutputSet { value })
        }
        _ => Err("not a report".to_owned()),
    }
}

/// A status, link, metric point or output sent: kept, or why not.
fn report(
    env: &BTreeMap<String, String>,
    version: &str,
    request: &CtxRequest,
) -> Result<(), String> {
    let mut stream = connect(env, Ctx::Task)?;
    match call(&mut stream, version, request)? {
        CtxAnswer::Reported => Ok(()),
        CtxAnswer::ReportRefused { reason }
        | CtxAnswer::Error { reason }
        | CtxAnswer::Refused { reason } => Err(reason),
        _ => Err("the agent answered with something else than the report".to_owned()),
    }
}

/// Which command connects, for the message outside a task.
#[derive(Debug, Clone, Copy)]
enum Ctx {
    Dag,
    Task,
}

/// Runs `schedr task-ctx secret get`: prints a secret the task declares (a key's value as
/// it is, with no newline; a whole secret as one line of JSON); the error is the message for
/// stderr, with the error kind.
///
/// # Errors
///
/// Outside a task, when the channel is gone, or when the secret can't be read (not declared,
/// not found, its storage down).
pub fn run_task_ctx_secret(
    command: &SecretCommand,
    env: &BTreeMap<String, String>,
    version: &str,
    out: &mut impl Write,
) -> Result<(), String> {
    let SecretCommand::Get { secret, storage } = command;
    let (path, key) = match secret.split_once('#') {
        Some((path, key)) => (path, Some(key)),
        None => (secret.as_str(), None),
    };
    let name = SecretName {
        storage: storage.clone(),
        path: path.to_owned(),
        key: key.map(str::to_owned),
        default: None,
    };
    name.check()?;
    let mut stream = connect(env, Ctx::Task)?;
    let request = CtxRequest::SecretGet { secret: name };
    let text = match call(&mut stream, version, &request)? {
        CtxAnswer::Secret {
            value: Value::String(text),
        } => text,
        CtxAnswer::Secret { value } => value.to_string(),
        CtxAnswer::SecretFailed { kind, reason } => return Err(format!("{reason} ({kind})")),
        CtxAnswer::Error { reason } | CtxAnswer::Refused { reason } => return Err(reason),
        _ => return Err("the agent answered with something else than the secret".to_owned()),
    };
    out.write_all(text.as_bytes())
        .map_err(|e| format!("can't write output: {e}"))
}

/// Runs `schedr task-ctx connection NAME`: prints a connection's values, its secrets filled
/// in (decision 174), as one line of JSON in the form `--params` takes, or with `--env
/// PREFIX` as `export PREFIX_PARAM='value'` lines for `eval` (each value quoted for the
/// shell, so nothing in one runs); the error is the message for stderr, with the error kind.
///
/// # Errors
///
/// Outside a task, when the channel is gone, when the prefix isn't a variable name's start,
/// or when the connection can't be opened (not declared, not in the DAG folder, a secret it
/// names unreadable).
pub fn run_task_ctx_connection(
    command: &ConnectionArgs,
    env: &BTreeMap<String, String>,
    version: &str,
    out: &mut impl Write,
) -> Result<(), String> {
    let ConnectionArgs {
        name, env: prefix, ..
    } = command;
    if let Some(prefix) = prefix {
        schedr_model::connection::check_prefix(prefix).map_err(|e| format!("--env {e}"))?;
    }
    let mut stream = connect(env, Ctx::Task)?;
    let request = match prefix {
        None => CtxRequest::ConnectionGet { name: name.clone() },
        Some(prefix) => CtxRequest::ConnectionEnvGet {
            name: name.clone(),
            prefix: prefix.clone(),
        },
    };
    let text = match call(&mut stream, version, &request)? {
        CtxAnswer::Connection { values } => {
            let shown = schedr_model::params::shown(&Value::Object(values.into_iter().collect()));
            format!("{shown}\n")
        }
        CtxAnswer::ConnectionEnv { variables } => exports(&variables),
        CtxAnswer::ConnectionFailed { kind, reason } => return Err(format!("{reason} ({kind})")),
        CtxAnswer::Error { reason } | CtxAnswer::Refused { reason } => return Err(reason),
        _ => return Err("the agent answered with something else than the connection".to_owned()),
    };
    out.write_all(text.as_bytes())
        .map_err(|e| format!("can't write output: {e}"))
}

/// Runs `schedr task-ctx cleanup add|list`: registers a handle before the work it cleans up
/// after, or, in a cleanup, prints the attempt's handles in registration order: one line of
/// JSON each, or with `--field` one field's raw value each; the error is the message for
/// stderr.
///
/// # Errors
///
/// Outside a task, when the channel is gone, when a field or `--json` can't be read, when the
/// agent refuses the handle (no cleanup declared, a type not declared, too large, already in
/// the cleanup) or the list (not in a cleanup), or when a handle lacks the field asked for.
pub fn run_task_ctx_cleanup(
    command: &CleanupCommand,
    env: &BTreeMap<String, String>,
    version: &str,
    out: &mut impl Write,
) -> Result<(), String> {
    match command {
        CleanupCommand::Add {
            handle_type,
            fields,
            json,
        } => {
            let value = handle_value(fields, json.as_deref())?;
            let mut stream = connect(env, Ctx::Task)?;
            let request = CtxRequest::HandleAdd {
                handle: CleanupHandle {
                    handle_type: handle_type.clone(),
                    value,
                },
            };
            match call(&mut stream, version, &request)? {
                CtxAnswer::HandleAdded => Ok(()),
                CtxAnswer::HandleRefused { reason }
                | CtxAnswer::Error { reason }
                | CtxAnswer::Refused { reason } => Err(reason),
                _ => Err("the agent answered with something else than the handle".to_owned()),
            }
        }
        CleanupCommand::List { handle_type, field } => {
            let mut stream = connect(env, Ctx::Task)?;
            let handles = match call(&mut stream, version, &CtxRequest::HandleList)? {
                CtxAnswer::Handles { handles } => handles,
                CtxAnswer::Error { reason } | CtxAnswer::Refused { reason } => return Err(reason),
                _ => return Err("the agent answered with something else than handles".to_owned()),
            };
            let text = listed(&handles, handle_type.as_deref(), field.field.as_deref())?;
            out.write_all(text.as_bytes())
                .map_err(|e| format!("can't write output: {e}"))
        }
    }
}

/// `schedr task-ctx resource set|get`: reports the value of the resource a `CommandResource`
/// setup creates (checked against its type at once), or prints the value a resource's
/// `cleanup_command` cleans up (as `--params` takes it: dates as text, tuples as lists).
///
/// # Errors
///
/// Outside a task, when the channel is gone, when a field or `--json` can't be read, or when
/// the agent refuses: `set` outside a setup, twice, or with a value of another type; `get`
/// outside a cleanup; a missing `--field`.
pub fn run_task_ctx_resource(
    command: &ResourceCommand,
    env: &BTreeMap<String, String>,
    version: &str,
    out: &mut impl Write,
) -> Result<(), String> {
    match command {
        ResourceCommand::Set { fields, json } => {
            let value = resource_value(fields, json.as_deref())?;
            let mut stream = connect(env, Ctx::Task)?;
            match call(&mut stream, version, &CtxRequest::ResourceSet { value })? {
                CtxAnswer::ResourceReported => Ok(()),
                CtxAnswer::ResourceRefused { reason }
                | CtxAnswer::Error { reason }
                | CtxAnswer::Refused { reason } => Err(reason),
                _ => Err("the agent answered with something else than the resource".to_owned()),
            }
        }
        ResourceCommand::Get { field } => {
            let mut stream = connect(env, Ctx::Task)?;
            let value = match call(&mut stream, version, &CtxRequest::ResourceGet)? {
                CtxAnswer::Resource { value } => schedr_model::params::shown(&value),
                CtxAnswer::ResourceRefused { reason }
                | CtxAnswer::Error { reason }
                | CtxAnswer::Refused { reason } => return Err(reason),
                _ => {
                    return Err(
                        "the agent answered with something else than the resource".to_owned()
                    );
                }
            };
            let text = printed(&value, field.field.as_deref())?;
            out.write_all(text.as_bytes())
                .map_err(|e| format!("can't write output: {e}"))
        }
    }
}

/// Runs `schedr task-ctx api`: prints the answer's body as one line of JSON.
///
/// # Errors
///
/// Outside a task, when `--data` isn't JSON, when the channel is gone, or when the API answers
/// an error status (its message).
pub fn run_task_ctx_api(
    (method, path, data, idempotency_key): (&str, &str, Option<&str>, Option<&str>),
    env: &BTreeMap<String, String>,
    version: &str,
    (out, err): (&mut impl Write, &mut impl Write),
) -> Result<(), String> {
    let body = data
        .map(|text| serde_json::from_str(text).map_err(|e| format!("--data isn't JSON: {e}")))
        .transpose()?;
    let request = CtxRequest::ApiCall {
        method: method.to_owned(),
        path: path.to_owned(),
        body,
        idempotency_key: idempotency_key.map(str::to_owned),
    };
    let answer = api_call(env, version, &request, err)?;
    out.write_all(format!("{answer}\n").as_bytes())
        .map_err(|e| format!("can't write output: {e}"))
}

/// Runs `schedr task-ctx events`: the event posted, or those listed, one line of JSON each.
///
/// # Errors
///
/// Outside a task, when `--data` or `--at` doesn't read, when the channel is gone, or when
/// the API refuses (its message).
pub fn run_task_ctx_events(
    command: &TaskEventsCommand,
    env: &BTreeMap<String, String>,
    version: &str,
    (out, err): (&mut impl Write, &mut impl Write),
) -> Result<(), String> {
    let request = match command {
        TaskEventsCommand::Post {
            name,
            key,
            data,
            at,
            idempotency_key,
        } => CtxRequest::ApiCall {
            method: "POST".to_owned(),
            path: "/api/v1/events".to_owned(),
            body: Some(event_body(
                (name, key),
                data.as_deref(),
                at.as_deref(),
                err,
            )?),
            idempotency_key: idempotency_key.clone(),
        },
        TaskEventsCommand::List { name, limit } => {
            let mut path = format!("/api/v1/events?limit={limit}");
            if let Some(name) = name {
                // Only a filter, not checked (agy's review of M5.4a): events stored before decision
                // note 60 keep names with `:`, `/` or `#`, and are listed by them as through the
                // API. Encoded, so such a name can't cut the query (Grok's review: `#` did).
                let _ = write!(path, "&name={}", query_value(name));
            }
            CtxRequest::ApiCall {
                method: "GET".to_owned(),
                path,
                body: None,
                idempotency_key: None,
            }
        }
    };
    let answer = api_call(env, version, &request, err)?;
    let text = match answer.get("events").and_then(Value::as_array) {
        Some(events) if matches!(command, TaskEventsCommand::List { .. }) => {
            events.iter().fold(String::new(), |mut text, event| {
                let _ = writeln!(text, "{event}");
                text
            })
        }
        _ => format!("{answer}\n"),
    };
    out.write_all(text.as_bytes())
        .map_err(|e| format!("can't write output: {e}"))
}

/// An event's body as the API takes it, posted or sent as a message: its name and key, its
/// data (JSON or `@file.json`) and its time (UTC without an offset), a warning about it written
/// to `err`.
fn event_body(
    (name, key): (&str, &str),
    data: Option<&str>,
    at: Option<&str>,
    err: &mut impl Write,
) -> Result<Value, String> {
    let data = given_event_data(data).map_err(|why| why.replace("--event-data", "--data"))?;
    let mut body = serde_json::json!({
        "name": name,
        "key": key,
        "data": data.unwrap_or_default(),
    });
    if let Some(text) = at {
        let parsed = schedr_model::times::parse_for(text).map_err(|why| format!("--at: {why}"))?;
        if let Some(warning) = parsed.warning {
            let _ = writeln!(err, "{warning}");
        }
        body["at"] = Value::String(parsed.at.to_string());
    }
    Ok(body)
}

/// `schedr-ctx parcels refuse`'s request, to the master.
fn refusal(id: &str, reason: &str, sender: Option<&str>) -> CtxRequest {
    CtxRequest::ApiCall {
        method: "POST".to_owned(),
        path: "/api/v1/parcels/refusals".to_owned(),
        body: Some(serde_json::json!({"id": id, "reason": reason, "sender": sender})),
        idempotency_key: None,
    }
}

/// Puts `pairs`, the `--annotation`s given, in `body` (decision 556).
fn annotate(body: &mut Value, pairs: &[String]) -> Result<(), String> {
    let annotations = schedr_model::annotations::Annotations::from_pairs(pairs)
        .map_err(|why| format!("--annotation: {why}"))?;
    if !annotations.is_empty() {
        body["annotations"] = annotations
            .iter()
            .map(|(k, v)| (k, Value::from(v)))
            .collect();
    }
    Ok(())
}

/// `schedr task-ctx messages send`: the message sent through the task's agent (decision note
/// 69), the API's answer printed, as one line of JSON.
///
/// # Errors
///
/// Data that isn't JSON, a time that doesn't read, or the API's refusal.
pub fn run_task_ctx_messages(
    command: &TaskMessagesCommand,
    env: &BTreeMap<String, String>,
    version: &str,
    (out, err): (&mut impl Write, &mut impl Write),
) -> Result<(), String> {
    let TaskMessagesCommand::Send {
        name,
        key,
        data,
        annotations,
        at,
        idempotency_key,
    } = command;
    let mut body = event_body((name, key), data.as_deref(), at.as_deref(), err)?;
    annotate(&mut body, annotations)?;
    let request = CtxRequest::ApiCall {
        method: "POST".to_owned(),
        path: "/api/v1/messages".to_owned(),
        body: Some(body),
        idempotency_key: idempotency_key.clone(),
    };
    let answer = api_call(env, version, &request, err)?;
    out.write_all(format!("{answer}\n").as_bytes())
        .map_err(|e| format!("can't write output: {e}"))
}

/// `schedr task-ctx parcels send`: the Parcel sent through the task's agent, which numbers it
/// for its ID (`parcels/addressing/id`); its ID printed. `parcels list`: the Parcels the task's
/// `parcels=` reader took, as one line of JSON (a script's way to them). `parcels refuse`: one
/// the run holds refused (decision 557).
///
/// # Errors
///
/// Data that isn't JSON, or the API's refusal.
pub fn run_task_ctx_parcels(
    command: &TaskParcelsCommand,
    env: &BTreeMap<String, String>,
    version: &str,
    (out, err): (&mut impl Write, &mut impl Write),
) -> Result<(), String> {
    let (to, depot, reply_to, data, annotations, key, in_reply_to, wait_for, idempotency_key) =
        match command {
            TaskParcelsCommand::List => {
                let mut stream = connect(env, Ctx::Task)?;
                // In pages, each within one message, printed as one list.
                let mut parcels = Vec::new();
                loop {
                    let from = parcels.len();
                    let answer = call(&mut stream, version, &CtxRequest::ParcelsGet { from })?;
                    let more = matches!(answer, CtxAnswer::Parcels { more: true, .. });
                    match values(answer)? {
                        Value::Array(page) if !page.is_empty() || !more => parcels.extend(page),
                        // One Parcel (a reader without `all=True`): printed as it came.
                        one @ Value::Object(_) if from == 0 && !more => {
                            return out
                                .write_all(format!("{one}\n").as_bytes())
                                .map_err(|e| format!("can't write output: {e}"));
                        }
                        _ => {
                            return Err(
                                "the agent answered an empty page with more to come".to_owned()
                            );
                        }
                    }
                    if !more {
                        break;
                    }
                }
                let parcels = Value::Array(parcels);
                return out
                    .write_all(format!("{parcels}\n").as_bytes())
                    .map_err(|e| format!("can't write output: {e}"));
            }
            TaskParcelsCommand::Refuse { id, reason, sender } => {
                let request = refusal(id, reason, sender.as_deref());
                return api_call(env, version, &request, err).map(|_| ());
            }
            TaskParcelsCommand::Send {
                to,
                depot,
                reply_to,
                data,
                annotations,
                key,
                in_reply_to,
                wait_for,
                idempotency_key,
            } => (
                to,
                depot,
                reply_to,
                data,
                annotations,
                key,
                in_reply_to,
                wait_for,
                idempotency_key,
            ),
        };
    let data =
        given_event_data(data.as_deref()).map_err(|why| why.replace("--event-data", "--data"))?;
    let mut body = serde_json::json!({"data": data.unwrap_or_default()});
    for (name, value) in [
        ("to", to),
        ("depot", depot),
        ("reply_to", reply_to),
        ("key", key),
        ("in_reply_to", in_reply_to),
        ("wait_for", wait_for),
    ] {
        if let Some(value) = value {
            body[name] = Value::String(value.clone());
        }
    }
    annotate(&mut body, annotations)?;
    let request = CtxRequest::ApiCall {
        method: "POST".to_owned(),
        path: "/api/v1/parcels".to_owned(),
        body: Some(body),
        idempotency_key: idempotency_key.clone(),
    };
    let answer = api_call(env, version, &request, err)?;
    let id = answer
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("the API's answer names no Parcel: {answer}"))?;
    out.write_all(format!("{id}\n").as_bytes())
        .map_err(|e| format!("can't write output: {e}"))
}

/// `text` as a query's value: all but unreserved characters percent-encoded.
fn query_value(text: &str) -> String {
    text.bytes().fold(String::new(), |mut encoded, byte| {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
        encoded
    })
}

/// An API call through the task's agent: the answer's body, or its error as the message.
fn api_call(
    env: &BTreeMap<String, String>,
    version: &str,
    request: &CtxRequest,
    err: &mut impl Write,
) -> Result<Value, String> {
    let mut stream = connect(env, Ctx::Task)?;
    // The agent waits for the master up to its limit, over reconnects: the answer comes then.
    stream
        .set_read_timeout(Some(
            schedr_model::ctx::API_CALL_LIMIT.saturating_add(ANSWER_TIMEOUT),
        ))
        .map_err(|e| format!("can't set up the connection: {e}"))?;
    let answer = call(&mut stream, version, request)?;
    if let CtxAnswer::ApiAnswer {
        note: Some(note), ..
    } = &answer
    {
        let _ = writeln!(err, "{note}");
    }
    match answer {
        CtxAnswer::ApiAnswer { status, body, .. } if status < 400 => Ok(body),
        CtxAnswer::ApiAnswer { status, body, .. } => {
            let why = body
                .get("error")
                .and_then(Value::as_str)
                .map_or_else(|| body.to_string(), str::to_owned);
            Err(format!("the API answered {status}: {why}"))
        }
        CtxAnswer::Error { reason } | CtxAnswer::Refused { reason } => Err(reason),
        _ => Err("the agent answered with something else than the API's answer".to_owned()),
    }
}

/// A resource's value: an object from `key=value` and `key:=json` fields, or any JSON from
/// `--json` (`--json 7` for `value=int`).
fn resource_value(fields: &[String], json: Option<&str>) -> Result<Value, String> {
    match json {
        Some(text) if fields.is_empty() => {
            serde_json::from_str(text).map_err(|e| format!("--json isn't JSON: {e}"))
        }
        Some(_) => Err("give the value as fields or as --json, not both".to_owned()),
        None => handle_value(fields, None),
    }
}

/// A handle's value from `key=value` and `key:=json` fields, or from `--json`.
fn handle_value(fields: &[String], json: Option<&str>) -> Result<Value, String> {
    if let Some(text) = json {
        if !fields.is_empty() {
            return Err("give the handle as fields or as --json, not both".to_owned());
        }
        let value: Value =
            serde_json::from_str(text).map_err(|e| format!("--json isn't JSON: {e}"))?;
        if !value.is_object() {
            return Err("--json must be one JSON object".to_owned());
        }
        return Ok(value);
    }
    let mut object = serde_json::Map::new();
    for field in fields {
        // A field is never quoted back: it may be a secret (B210).
        let Some((name, text)) = field.split_once('=') else {
            return Err("a field isn't `key=value` or `key:=json`".to_owned());
        };
        let (name, value) = match name.strip_suffix(':') {
            Some(name) => {
                let value = serde_json::from_str(text)
                    .map_err(|e| format!("the value of `{name}` isn't JSON: {e}"))?;
                (name, value)
            }
            None => (name, Value::String(text.to_owned())),
        };
        if name.is_empty() {
            return Err("a field has no key (`=value`)".to_owned());
        }
        if object.insert(name.to_owned(), value).is_some() {
            return Err(format!("the field `{name}` is given twice"));
        }
    }
    Ok(Value::Object(object))
}

/// The handles as printed, of one type if asked: each as a line of JSON, or its field's raw
/// value.
fn listed(
    handles: &[CleanupHandle],
    handle_type: Option<&str>,
    field: Option<&str>,
) -> Result<String, String> {
    let mut text = String::new();
    let wanted = handles
        .iter()
        .filter(|handle| handle_type.is_none_or(|name| name == handle.handle_type));
    for handle in wanted {
        if field.is_some() {
            text.push_str(&printed(&handle.value, field)?);
        } else {
            let line = serde_json::to_string(handle).map_err(|e| e.to_string())?;
            let _ = writeln!(text, "{line}");
        }
    }
    Ok(text)
}

/// `export NAME='value'` lines, one per variable, in order, single-quoted for the shell (a
/// `'` written `'\''`): the agent named them, its files written already.
fn exports(variables: &BTreeMap<String, String>) -> String {
    let mut lines = String::new();
    for (variable, text) in variables {
        let quoted = text.replace('\'', "'\\''");
        let _ = writeln!(lines, "export {variable}='{quoted}'");
    }
    lines
}

/// `schedr task-ctx extension call` (decision 518): the service's result printed as JSON.
fn service_call(
    env: &BTreeMap<String, String>,
    version: &str,
    (method, args): (&str, Option<&str>),
    out: &mut impl Write,
) -> Result<(), String> {
    let args = given_event_data(args)
        .map_err(|why| why.replace("--event-data", "--args"))?
        .unwrap_or(Value::Null);
    let mut stream = connect(env, Ctx::Task)?;
    let request = CtxRequest::ServiceCall {
        method: method.to_owned(),
        args,
    };
    let result = match call(&mut stream, version, &request)? {
        CtxAnswer::ServiceAnswer { result } => result,
        CtxAnswer::Error { reason }
        | CtxAnswer::Refused { reason }
        | CtxAnswer::ReportRefused { reason } => return Err(reason),
        _ => return Err("the agent answered with something else".to_owned()),
    };
    writeln!(out, "{result}").map_err(|e| format!("can't write output: {e}"))
}

/// The values an answer holds, as printed: params in the JSON form `--params` takes.
fn values(answer: CtxAnswer) -> Result<Value, String> {
    match answer {
        CtxAnswer::Params { params } => Ok(schedr_model::params::shown(&params)),
        CtxAnswer::Run(run) => serde_json::to_value(run).map_err(|e| e.to_string()),
        // In the Python codec, as a task is handed them: unwrapped as params are (agy's review
        // of M5.5d1 and d3).
        CtxAnswer::Parcels { parcels, .. } => Ok(schedr_model::params::shown(&parcels)),
        CtxAnswer::Error { reason } | CtxAnswer::Refused { reason } => Err(reason),
        CtxAnswer::Welcome => Err("the agent answered `welcome` to a request".to_owned()),
        CtxAnswer::ApiAnswer { .. } => {
            Err("the agent answered with the API's answer to another request".to_owned())
        }
        CtxAnswer::HandleAdded | CtxAnswer::HandleRefused { .. } | CtxAnswer::Handles { .. } => {
            Err("the agent answered with a cleanup handle to another request".to_owned())
        }
        CtxAnswer::ResourceReported
        | CtxAnswer::Resource { .. }
        | CtxAnswer::ResourceRefused { .. } => {
            Err("the agent answered with a resource to another request".to_owned())
        }
        CtxAnswer::Reported | CtxAnswer::ReportRefused { .. } | CtxAnswer::StopReason { .. } => {
            Err("the agent answered with a report to another request".to_owned())
        }
        CtxAnswer::ServiceAnswer { .. } => {
            Err("the agent answered with a service's result to another request".to_owned())
        }
        // Never printed in a message: it may hold a value.
        CtxAnswer::Secret { .. }
        | CtxAnswer::SecretFailed { .. }
        | CtxAnswer::Connection { .. }
        | CtxAnswer::ConnectionEnv { .. }
        | CtxAnswer::ConnectionFailed { .. } => {
            Err("the agent answered with a secret to another request".to_owned())
        }
    }
}

/// The output: the values as one line of JSON, or one field's raw value (text as it is,
/// anything else as JSON), each with a newline.
fn printed(values: &Value, field: Option<&str>) -> Result<String, String> {
    let Some(name) = field else {
        return Ok(format!("{values}\n"));
    };
    match values.get(name) {
        Some(Value::String(text)) => Ok(format!("{text}\n")),
        Some(value) => Ok(format!("{value}\n")),
        None => Err(format!("there is no field `{name}`")),
    }
}

/// A connection of this call's own: a fresh stream pair, one end sent to the agent over the
/// task's channel.
fn connect(env: &BTreeMap<String, String>, what: Ctx) -> Result<UnixStream, String> {
    let Some(text) = env.get(CTX_FD_ENV) else {
        let (command, python) = match what {
            Ctx::Dag => ("dag-ctx", "reads `dag_ctx`"),
            Ctx::Task => ("task-ctx", "reads `task_ctx`"),
        };
        return Err(format!(
            "`schedr {command}` must be run inside a schedr task: a command task's processes \
             can use it ({CTX_FD_ENV} isn't set here); a Python task {python}"
        ));
    };
    let fd: i32 = text
        .parse()
        .map_err(|_| format!("{CTX_FD_ENV}=`{text}` isn't a descriptor number"))?;
    let channel = inherited_datagram(fd).map_err(|e| channel_lost(fd, e))?;
    let (mine, theirs) = UnixStream::pair().map_err(|e| format!("can't make a connection: {e}"))?;
    send_end(&channel, &OwnedFd::from(theirs), ANSWER_TIMEOUT).map_err(|e| {
        match e.raw_os_error() {
            _ if e.kind() == io::ErrorKind::TimedOut => format!(
                "the task's agent didn't take the call within {}s",
                ANSWER_TIMEOUT.as_secs()
            ),
            Some(code) if code == rustix::io::Errno::CONNREFUSED.raw_os_error() => {
                "the task's agent no longer serves its context: the task has ended (a process it \
             left running can't read it)"
                    .to_owned()
            }
            _ => format!("can't reach the task's agent: {e}"),
        }
    })?;
    mine.set_read_timeout(Some(ANSWER_TIMEOUT))
        .and_then(|()| mine.set_write_timeout(Some(ANSWER_TIMEOUT)))
        .map_err(|e| format!("can't set up the connection: {e}"))?;
    Ok(mine)
}

/// Why the inherited channel can't be used, for the message.
fn channel_lost(fd: i32, error: Inherited) -> String {
    let closed = format!(
        "a parent process closed it (Python's `subprocess` closes inherited descriptors unless \
         given `pass_fds=[{fd}]`; in a Python script, `from schedr.script import dag_ctx` reads \
         the same values)"
    );
    match error {
        Inherited::Closed(_) => {
            format!("the task's context channel ({CTX_FD_ENV}={fd}) isn't open here: {closed}")
        }
        Inherited::NotChannel(_) => format!(
            "descriptor {fd} ({CTX_FD_ENV}) isn't the task's context channel any more: {closed}, \
             and the number was reused"
        ),
        other => format!("the task's context channel ({CTX_FD_ENV}={fd}): {other}"),
    }
}

/// Sends `end` over the channel in one datagram (`SCM_RIGHTS`), waiting for room in it until
/// `wait` ([`ANSWER_TIMEOUT`]): never blocking on the send itself (the inherited socket is shared with
/// every process of the task, and may block).
fn send_end(channel: &OwnedFd, end: &OwnedFd, wait: Duration) -> io::Result<()> {
    let deadline = Instant::now() + wait;
    let ends = [end.as_fd()];
    loop {
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut control = SendAncillaryBuffer::new(&mut space);
        if !control.push(SendAncillaryMessage::ScmRights(&ends)) {
            return Err(io::Error::other("no room for the descriptor"));
        }
        match rustix::net::sendmsg(channel, &[IoSlice::new(b"c")], &mut control, SEND_FLAGS) {
            Ok(_) => return Ok(()),
            Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => {}
            Err(errno) => return Err(errno.into()),
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let left = rustix::event::Timespec::try_from(left).map_err(io::Error::other)?;
        let mut room = [PollFd::new(channel, PollFlags::OUT)];
        match rustix::event::poll(&mut room, Some(&left)) {
            Ok(_) | Err(rustix::io::Errno::INTR) => {}
            Err(errno) => return Err(errno.into()),
        }
    }
}

/// The send doesn't wait (`MSG_DONTWAIT`), nor raise `SIGPIPE` (Linux's flag; elsewhere
/// Rust's runtime ignores it already).
#[cfg(target_os = "linux")]
const SEND_FLAGS: SendFlags = SendFlags::DONTWAIT.union(SendFlags::NOSIGNAL);
#[cfg(not(target_os = "linux"))]
const SEND_FLAGS: SendFlags = SendFlags::DONTWAIT;

/// The handshake, then `request`'s answer.
fn call(
    stream: &mut (impl Read + Write),
    version: &str,
    request: &CtxRequest,
) -> Result<CtxAnswer, String> {
    let hello = CtxRequest::Hello {
        protocol: CTX_PROTOCOL,
        schedr_version: version.to_owned(),
    };
    // An agent refusing the connection (too many open) says why before closing it, maybe
    // before the hello arrives: its answer is read even when the hello can't be written.
    let said = write_message(stream, &hello);
    let answer = match (read_answer(stream), said) {
        (Ok(answer), _) => answer,
        (Err(_), Err(not_said)) => return Err(not_said),
        (Err(not_read), Ok(())) => return Err(not_read),
    };
    match answer {
        CtxAnswer::Welcome => {}
        CtxAnswer::Refused { reason } | CtxAnswer::Error { reason } => return Err(reason),
        CtxAnswer::Secret { .. }
        | CtxAnswer::Connection { .. }
        | CtxAnswer::ConnectionEnv { .. } => {
            return Err("the agent answered hello with a secret".to_owned());
        }
        other => return Err(format!("the agent answered hello with {other:?}")),
    }
    write_message(stream, request)?;
    read_answer(stream)
}

fn lost(e: &io::Error) -> String {
    match e.kind() {
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => format!(
            "the task's agent didn't answer within {}s",
            ANSWER_TIMEOUT.as_secs()
        ),
        io::ErrorKind::UnexpectedEof
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::BrokenPipe => {
            "the task's agent closed the connection without an answer (the task may have ended)"
                .to_owned()
        }
        _ => format!("talking to the task's agent: {e}"),
    }
}

fn write_message(stream: &mut impl Write, request: &CtxRequest) -> Result<(), String> {
    let body = serde_json::to_vec(request).map_err(|e| e.to_string())?;
    // Over the channel's limit the agent would close it unanswered (agy's review of M5.2i6: an
    // output near 1 MiB): said here instead.
    if body.len() > MAX_CTX_MESSAGE_SIZE as usize {
        return Err(format!(
            "the request takes {} bytes, over the task context's limit of {MAX_CTX_MESSAGE_SIZE}",
            body.len()
        ));
    }
    let size = u32::try_from(body.len()).map_err(|e| e.to_string())?;
    stream
        .write_all(&size.to_be_bytes())
        .and_then(|()| stream.write_all(&body))
        .map_err(|e| lost(&e))
}

fn read_answer(stream: &mut impl Read) -> Result<CtxAnswer, String> {
    let mut header = [0; 4];
    stream.read_exact(&mut header).map_err(|e| lost(&e))?;
    let size = u32::from_be_bytes(header);
    if size > MAX_CTX_MESSAGE_SIZE {
        return Err(format!(
            "the agent's answer of {size} bytes is over the limit of {MAX_CTX_MESSAGE_SIZE}"
        ));
    }
    let mut body = vec![0; size as usize];
    stream.read_exact(&mut body).map_err(|e| lost(&e))?;
    serde_json::from_slice(&body).map_err(|e| format!("the agent's answer doesn't read: {e}"))
}

/// `schedr task-ctx extension metric`'s request: its value a finite number, each label
/// `name=value`.
fn metric_request(name: &str, value: &str, labels: &[String]) -> Result<CtxRequest, String> {
    let value = value
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())
        .ok_or_else(|| format!("the value `{value}` isn't a number"))?;
    let labels = labels
        .iter()
        .map(|label| {
            label
                .split_once('=')
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .ok_or_else(|| format!("`--label {label}` isn't `name=value`"))
        })
        .collect::<Result<_, _>>()?;
    Ok(CtxRequest::MetricAdd {
        name: name.to_owned(),
        value,
        labels,
    })
}

/// `--event-data`'s JSON, given as text or `@file`; none when not given.
///
/// # Errors
///
/// What is wrong with it.
pub fn given_event_data(given: Option<&str>) -> Result<Option<serde_json::Value>, String> {
    let Some(given) = given else {
        return Ok(None);
    };
    let text = match given.strip_prefix('@') {
        Some(path) => std::fs::read_to_string(path)
            .map_err(|e| format!("--event-data: can't read `{path}`: {e}"))?,
        None => given.to_owned(),
    };
    serde_json::from_str(&text)
        .map(Some)
        .map_err(|e| format!("--event-data must be JSON: {e}"))
}
