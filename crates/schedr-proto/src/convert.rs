//! Conversions between protocol enums and `schedr-model`, and the master's reaction to each
//! rejection reason.

use jiff::Timestamp;
use schedr_model::runner::{ErrorSummary, ParsedFile};
use schedr_model::{AttemptStatus, CleanupResult, RunKind};

use crate::pb;

#[cfg(test)]
mod tests;

/// `time` as a protocol timestamp: its nanoseconds count forward, before 1970 too, as protobuf
/// defines them (jiff's go back there).
#[must_use]
pub fn proto_time(time: Timestamp) -> prost_types::Timestamp {
    let (seconds, nanos) = (time.as_second(), time.subsec_nanosecond());
    if nanos < 0 {
        return prost_types::Timestamp {
            seconds: seconds - 1,
            nanos: nanos + 1_000_000_000,
        };
    }
    prost_types::Timestamp { seconds, nanos }
}

/// A protocol timestamp as a time, if it is one.
#[must_use]
pub fn time_of(time: &prost_types::Timestamp) -> Option<Timestamp> {
    Timestamp::new(time.seconds, time.nanos).ok()
}

/// A protocol value that has no `schedr-model` equivalent.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConversionError {
    /// An enum value that is unspecified (0) or unknown to this version.
    #[error("{field}: unspecified or unknown value {value}")]
    UnknownEnumValue {
        /// The field, e.g. `Finished.status`.
        field: &'static str,
        /// The raw value received.
        value: i32,
    },
    /// A run kind name that isn't a `RunKind`.
    #[error("RunInfo.kind: unknown run kind `{0}`")]
    UnknownRunKind(String),
    /// A parse upload's messages out of order (see [`ParseUpload`]).
    #[error("{0}")]
    BadUpload(String),
    /// A DAG in a parsed file that isn't valid DAG JSON.
    #[error("ParsedFile `{path}`: DAG {index} isn't valid DAG JSON: {reason}")]
    InvalidDagJson {
        /// The file.
        path: String,
        /// The DAG's position in the file's list.
        index: usize,
        /// Why it doesn't parse.
        reason: String,
    },
    /// A connection in a parsed file that isn't valid connection JSON.
    #[error("ParsedFile `{path}`: connection {index} isn't valid: {reason}")]
    InvalidConnectionJson {
        /// The file.
        path: String,
        /// The connection's position in the file's list.
        index: usize,
        /// Why it doesn't parse.
        reason: String,
    },
}

/// The protocol's form of a parsed file: each DAG as DAG JSON bytes, each connection as its
/// JSON.
///
/// # Panics
///
/// Never: model DAGs always serialize (their maps have string keys).
#[must_use]
pub fn parsed_file_to_proto(file: &ParsedFile) -> pb::ParsedFile {
    pb::ParsedFile {
        path: file.path.clone(),
        dag_json: file
            .dags
            .iter()
            .map(|dag| serde_json::to_vec(dag).expect("a DAG always serializes"))
            .collect(),
        import_error: file.error.as_ref().map(|e| pb::ImportError {
            exception: e.exception.clone(),
            message: e.message.clone(),
            traceback: e.traceback.clone(),
        }),
        connection_json: file
            .connections
            .iter()
            .map(|c| serde_json::to_vec(c).expect("a connection always serializes"))
            .collect(),
        script_roots: file.script_roots.clone(),
    }
}

/// A parse result as an upload's messages: the header (without files), then each file in
/// a message of its own (B35).
#[must_use]
pub fn parse_upload_parts(mut result: pb::ParseResult) -> Vec<pb::ParseResultPart> {
    let files = std::mem::take(&mut result.files);
    let mut parts = Vec::with_capacity(files.len() + 1);
    parts.push(pb::ParseResultPart {
        part: Some(pb::parse_result_part::Part::Header(result)),
    });
    parts.extend(files.into_iter().map(|file| pb::ParseResultPart {
        part: Some(pb::parse_result_part::Part::File(file)),
    }));
    parts
}

/// Collects an upload's messages back into one parse result, as they arrive.
#[derive(Debug, Default)]
pub struct ParseUpload {
    result: Option<pb::ParseResult>,
}

impl ParseUpload {
    /// Takes the next message.
    ///
    /// # Errors
    ///
    /// [`ConversionError::BadUpload`] when the first message isn't the header, a later one is,
    /// or one is empty.
    pub fn add(&mut self, part: pb::ParseResultPart) -> Result<(), ConversionError> {
        match (part.part, &mut self.result) {
            (Some(pb::parse_result_part::Part::Header(header)), None) => {
                self.result = Some(header);
                Ok(())
            }
            (Some(pb::parse_result_part::Part::File(file)), Some(result)) => {
                result.files.push(file);
                Ok(())
            }
            (Some(pb::parse_result_part::Part::Header(_)), Some(_)) => Err(
                ConversionError::BadUpload("a second header in one parse upload".to_owned()),
            ),
            (Some(pb::parse_result_part::Part::File(_)), None) => Err(ConversionError::BadUpload(
                "a parse upload must start with its header".to_owned(),
            )),
            (None, _) => Err(ConversionError::BadUpload(
                "an empty message in a parse upload".to_owned(),
            )),
        }
    }

    /// The whole parse result.
    ///
    /// # Errors
    ///
    /// [`ConversionError::BadUpload`] when no header arrived.
    pub fn finish(self) -> Result<pb::ParseResult, ConversionError> {
        self.result.ok_or_else(|| {
            ConversionError::BadUpload("a parse upload without its header".to_owned())
        })
    }
}

/// A parsed file from its protocol form (without its warnings, which the protocol doesn't
/// carry).
///
/// # Errors
///
/// Returns [`ConversionError::InvalidDagJson`] for a DAG that doesn't parse as DAG JSON (the
/// master's validation then reports the problems of DAGs that do).
pub fn parsed_file_from_proto(file: pb::ParsedFile) -> Result<ParsedFile, ConversionError> {
    let dags = file
        .dag_json
        .iter()
        .enumerate()
        .map(|(index, bytes)| {
            serde_json::from_slice(bytes).map_err(|e| ConversionError::InvalidDagJson {
                path: file.path.clone(),
                index,
                reason: e.to_string(),
            })
        })
        .collect::<Result<_, _>>()?;
    let connections = file
        .connection_json
        .iter()
        .enumerate()
        .map(|(index, bytes)| {
            serde_json::from_slice(bytes).map_err(|e| ConversionError::InvalidConnectionJson {
                path: file.path.clone(),
                index,
                reason: e.to_string(),
            })
        })
        .collect::<Result<_, _>>()?;
    Ok(ParsedFile {
        script_roots: file.script_roots,
        dags,
        connections,
        error: file.import_error.map(|e| ErrorSummary {
            exception: e.exception,
            message: e.message,
            traceback: e.traceback,
        }),
        path: file.path,
        // Not in the protocol: only `schedr dags check` shows them.
        warnings: Vec::new(),
    })
}

/// The protocol's attempt status for a model status.
#[must_use]
pub const fn attempt_status_to_proto(status: AttemptStatus) -> pb::AttemptStatus {
    match status {
        AttemptStatus::Success => pb::AttemptStatus::Success,
        AttemptStatus::Failed => pb::AttemptStatus::Failed,
        AttemptStatus::TimedOut => pb::AttemptStatus::TimedOut,
        AttemptStatus::OomKilled => pb::AttemptStatus::OomKilled,
        AttemptStatus::Cancelled => pb::AttemptStatus::Cancelled,
        AttemptStatus::Interrupted => pb::AttemptStatus::Interrupted,
        AttemptStatus::Lost => pb::AttemptStatus::Lost,
        AttemptStatus::AssignmentExpired => pb::AttemptStatus::AssignmentExpired,
    }
}

/// The model result for a raw protocol value (as found in `CleanupResult.status`).
///
/// # Errors
///
/// Returns [`ConversionError::UnknownEnumValue`] for `UNSPECIFIED` or an unknown value.
pub fn cleanup_result_from_proto(value: i32) -> Result<CleanupResult, ConversionError> {
    let unknown = ConversionError::UnknownEnumValue {
        field: "CleanupResult.status",
        value,
    };
    Ok(
        match pb::CleanupStatus::try_from(value).map_err(|_| unknown.clone())? {
            pb::CleanupStatus::Unspecified => return Err(unknown),
            pb::CleanupStatus::Ok => CleanupResult::Ok,
            pb::CleanupStatus::Failed => CleanupResult::Failed,
            pb::CleanupStatus::NotNeeded => CleanupResult::NotNeeded,
        },
    )
}

/// The model status for a raw protocol value (as found in `Finished.status`).
///
/// # Errors
///
/// Returns [`ConversionError::UnknownEnumValue`] for `UNSPECIFIED` or an unknown value.
pub fn attempt_status_from_proto(value: i32) -> Result<AttemptStatus, ConversionError> {
    let unknown = ConversionError::UnknownEnumValue {
        field: "Finished.status",
        value,
    };
    Ok(
        match pb::AttemptStatus::try_from(value).map_err(|_| unknown.clone())? {
            pb::AttemptStatus::Unspecified => return Err(unknown),
            pb::AttemptStatus::Success => AttemptStatus::Success,
            pb::AttemptStatus::Failed => AttemptStatus::Failed,
            pb::AttemptStatus::TimedOut => AttemptStatus::TimedOut,
            pb::AttemptStatus::OomKilled => AttemptStatus::OomKilled,
            pb::AttemptStatus::Cancelled => AttemptStatus::Cancelled,
            pb::AttemptStatus::Interrupted => AttemptStatus::Interrupted,
            pb::AttemptStatus::Lost => AttemptStatus::Lost,
            pb::AttemptStatus::AssignmentExpired => AttemptStatus::AssignmentExpired,
        },
    )
}

/// The name a run kind travels as in `RunInfo.kind`.
#[must_use]
pub fn run_kind_to_proto(kind: RunKind) -> String {
    kind.to_string()
}

/// The run kind for a `RunInfo.kind` name.
///
/// # Errors
///
/// Returns [`ConversionError::UnknownRunKind`] for a name that isn't a `RunKind`.
pub fn run_kind_from_proto(name: &str) -> Result<RunKind, ConversionError> {
    RunKind::named(name).ok_or_else(|| ConversionError::UnknownRunKind(name.to_owned()))
}

/// How the master reacts to a rejection (see archive/PROJECT.md, Task rejections). A rejection
/// never uses up a retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RejectReaction {
    /// A momentary condition: requeue at once, any worker.
    Temporary,
    /// This worker can't run it: don't offer this attempt to it again; when every eligible
    /// worker rejected it, the task is `unschedulable`.
    WorkerSpecific,
    /// The code isn't on the worker yet (git-sync lagging): retry after roughly the sync
    /// interval plus settle time, any worker.
    CodeNotThereYet,
}

/// The master's reaction to a raw `Rejected.reason`.
///
/// # Errors
///
/// Returns [`ConversionError::UnknownEnumValue`] for `UNSPECIFIED` or an unknown value.
pub fn reject_reaction(reason: i32) -> Result<RejectReaction, ConversionError> {
    use pb::RejectReason as R;
    let unknown = ConversionError::UnknownEnumValue {
        field: "Rejected.reason",
        value: reason,
    };
    Ok(match R::try_from(reason).map_err(|_| unknown.clone())? {
        R::Unspecified => return Err(unknown),
        // Given back from a waiting queue (decision 509): ready again, any worker.
        R::NoFreeSlot | R::Draining | R::Withdrawn => RejectReaction::Temporary,
        // A service not ready (DN29) waits as code on its way does.
        R::ScriptReferenceNotFound | R::DagFileMissing | R::CodeMismatch | R::ExtensionNotReady => {
            RejectReaction::CodeNotThereYet
        }
        R::InterpreterUndefined
        | R::ExtensionUndefined
        | R::ScriptRootUnknown
        | R::MemoryBudgetTooLarge
        | R::DiskNotWritable
        | R::InvalidSpecification => RejectReaction::WorkerSpecific,
    })
}
