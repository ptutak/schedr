//! `[dags]`, `[scripts]` and the interpreters.

use super::{
    BTreeMap, DEFAULT_DAG_INTERPRETER, Deserialize, Duration, DurationText, JsonSchema, PathBuf,
    PathList, Serialize, deserialize_duration, serialize_duration,
};

/// How the built-in `python` interpreter was chosen when nothing looked further.
pub const BUILTIN_PYTHON_ORIGIN: &str = "built-in default";

/// `[dags]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct DagsSection {
    /// The DAG directories (`SCHEDR_DAG_PATH`).
    pub path: PathList,
    /// Root renames: name → one of the `path` entries.
    pub roots: BTreeMap<String, PathBuf>,
    /// The `[interpreters]` entry used for parsing and for Python tasks.
    pub interpreter: String,
    /// How often the roots are scanned for changes.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub poll_interval: Duration,
    /// How long a root must stay unchanged before its new content hash is computed.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub settle_time: Duration,
    /// How long one DAG file may take to import before the agent stops its runner.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub parse_file_timeout: Duration,
    /// How many DAG files are parsed at once, each in a process of its own. Capped at the cores
    /// the agent may use; 1 parses them one at a time.
    pub parse_concurrency: u32,
}

impl Default for DagsSection {
    /// No DAG directories, the `python` interpreter, polling every 30 s with a 5 s settle time,
    /// 60 s per file to import.
    fn default() -> Self {
        Self {
            path: PathList::default(),
            roots: BTreeMap::new(),
            interpreter: DEFAULT_DAG_INTERPRETER.to_owned(),
            poll_interval: Duration::from_secs(30),
            settle_time: Duration::from_secs(5),
            parse_file_timeout: Duration::from_secs(60),
            parse_concurrency: 4,
        }
    }
}

/// `[scripts]`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ScriptsSection {
    /// The script directories (`SCHEDR_SCRIPT_PATH`).
    pub path: PathList,
    /// Root renames: name → one of the `path` entries.
    pub roots: BTreeMap<String, PathBuf>,
}

/// An `[interpreters]` entry: a plain path, or a table with fork server settings.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "InterpreterRepr", into = "InterpreterRepr")]
pub struct Interpreter {
    /// The executable.
    pub path: PathBuf,
    /// Whether Python tasks start from a fork server (M2.5; off by default).
    pub fork_server: bool,
    /// The libraries the fork server preloads.
    pub preload: Vec<String>,
}

impl Interpreter {
    /// An interpreter given by its path only (spawn, no preloading).
    #[must_use]
    pub fn path(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            fork_server: false,
            preload: Vec::new(),
        }
    }
}

/// How an interpreter is written in TOML.
#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(untagged)]
pub(super) enum InterpreterRepr {
    /// `python = "/usr/bin/python3"`.
    Path(PathBuf),
    /// `[interpreters.etl-venv]` with `path`, `fork_server`, `preload`.
    Table(InterpreterTable),
}

/// The table form of an interpreter.
#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct InterpreterTable {
    /// The executable.
    pub(super) path: PathBuf,
    /// Whether Python tasks start from a fork server (M2.5; off by default).
    #[serde(default)]
    pub(super) fork_server: bool,
    /// The libraries the fork server preloads.
    #[serde(default)]
    pub(super) preload: Vec<String>,
}

impl From<Interpreter> for InterpreterRepr {
    /// The plain path when that says it all, else the table.
    fn from(interpreter: Interpreter) -> Self {
        if !interpreter.fork_server && interpreter.preload.is_empty() {
            Self::Path(interpreter.path)
        } else {
            Self::Table(InterpreterTable {
                path: interpreter.path,
                fork_server: interpreter.fork_server,
                preload: interpreter.preload,
            })
        }
    }
}

impl From<InterpreterRepr> for Interpreter {
    fn from(repr: InterpreterRepr) -> Self {
        match repr {
            InterpreterRepr::Path(path) => Self::path(path),
            InterpreterRepr::Table(t) => Self {
                path: t.path,
                fork_server: t.fork_server,
                preload: t.preload,
            },
        }
    }
}
