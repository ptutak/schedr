//! `[master]`.

use super::{
    Deserialize, Duration, DurationText, IpAddr, Ipv4Addr, JsonSchema, Serialize,
    deserialize_duration, serialize_duration,
};

/// `[master]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct MasterSection {
    /// The address `schedr master` listens on (all interfaces by default; `schedr standalone`
    /// always listens on 127.0.0.1).
    pub bind: IpAddr,
    /// The gRPC port workers connect to.
    pub grpc_port: u16,
    /// The time between SIGTERM and SIGKILL when an attempt is cancelled.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub cancel_grace: Duration,
    /// How long a task's code may be missing on every eligible worker (git-sync not there
    /// yet) before the task is `unschedulable`.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub code_wait: Duration,
    /// How long a worker has for a parse job before it goes to another worker (or the same one
    /// again, if no other has that code). Raise it for DAG folders so large that parsing one
    /// takes longer; each file still has `[dags] parse_file_timeout`.
    #[serde(
        deserialize_with = "deserialize_duration",
        serialize_with = "serialize_duration"
    )]
    #[schemars(with = "DurationText")]
    pub parse_job_timeout: Duration,
    /// Whether rounds visit only busy DAGs and the quiet ones they wake (a run queued or
    /// ended, a command, a new version, a fire time coming up), instead of every DAG every
    /// round. `false` visits every DAG every round.
    pub quiet_dags: bool,
}

impl Default for MasterSection {
    /// All interfaces, port 8070, messages up to 64 MiB, 30 s grace, 10 min for missing code,
    /// 10 min for a parse job; a
    /// task set aside for 60 s, listening tried again every 30 min; quiet DAGs on, quiet 60 s
    /// after a run, woken 60 s ahead, every DAG visited within 60 s.
    fn default() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            grpc_port: 8070,
            cancel_grace: Duration::from_secs(30),
            parse_job_timeout: Duration::from_mins(10),
            code_wait: Duration::from_mins(10),
            quiet_dags: true,
        }
    }
}
