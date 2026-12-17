//! The deployment: its nodes, masters, workers, postmen, warnings and problems.

use super::{Deserialize, Serialize, Timestamp, ToSchema, WorkerRecord, mask_text};
use schedr_model::{RunId, WorkId, WorkerId};

/// A worker in the registry (kept after it is gone, so its logs can be found).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerView {
    /// Its ID.
    #[schema(value_type = String)]
    pub worker_id: WorkerId,
    /// `active`, `draining`, `disconnected`, `offline` or `lost`.
    pub state: String,
    /// The incarnation of its agent process it last registered with.
    pub incarnation_id: String,
    /// The queues it serves.
    pub queues: Vec<String>,
    /// Its task slots.
    pub slots: u32,
    /// Its tasks still running, against `slots` (its wait steps apart).
    pub running: u32,
    /// Its wait steps still running, against `watcher_slots` (0 from an older webserver).
    #[serde(default)]
    pub running_wait_steps: u32,
    /// Its schedr version.
    pub schedr_version: String,
    /// Its protocol version (`major.minor`).
    pub protocol_version: String,
    /// Where its log endpoint listens (where a gone worker's logs were served).
    pub log_endpoint: String,
    /// When it last registered.
    pub registered_at: Timestamp,
    /// The last sign of life the master recorded (at most once per heartbeat interval).
    pub last_heartbeat_at: Timestamp,
    /// When it went offline or was lost.
    pub offline_at: Option<Timestamp>,
    /// Drained for maintenance (`schedr workers drain`): no new tasks until resumed.
    pub drained: bool,
    /// What is wrong with it now, as it last reported (e.g. a disabled fork server).
    #[serde(default)]
    pub warnings: Vec<WarningView>,
    /// The master it registered with last (a master's ID, as on `GET /api/v1/deployment`):
    /// kept while it is disconnected; none from an older agent's registration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub master_id: Option<String>,
    /// Its slots for wait steps.
    #[serde(default)]
    pub watcher_slots: u32,
    /// The processes running its wait steps, as its last heartbeat said (decision 343), and
    /// code sets whose hosts were lost.
    #[serde(default)]
    pub watcher_hosts: Vec<WatcherHostView>,
    /// Its memory as it last said (M5.1j, the Workers page's Memory column); none from an
    /// older worker, or one that hasn't said yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<WorkerMemoryView>,
}

/// A worker's memory, as it last said (at most a minute old while it heartbeats).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerMemoryView {
    /// Its whole memory, in bytes: the agent, its fork servers, wait step hosts and running
    /// tasks.
    pub whole_bytes: u64,
    /// Its running tasks' together.
    pub tasks_bytes: u64,
    /// Its container's memory; none outside a cgroup v2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_bytes: Option<u64>,
    /// Its container's limit; none when unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_limit_bytes: Option<u64>,
}

impl From<&schedr_model::usage::WorkerUsage> for WorkerMemoryView {
    fn from(usage: &schedr_model::usage::WorkerUsage) -> Self {
        Self {
            whole_bytes: usage
                .process
                .resident_bytes
                .saturating_add(usage.fork_servers_bytes)
                .saturating_add(usage.watcher_hosts_bytes)
                .saturating_add(usage.services_bytes)
                .saturating_add(usage.tasks_bytes),
            tasks_bytes: usage.tasks_bytes,
            container_bytes: usage.process.container_bytes,
            container_limit_bytes: usage.process.container_limit_bytes,
        }
    }
}

/// A process running a worker's wait steps, or a code set whose hosts were lost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WatcherHostView {
    /// The code it runs: its folders' names, the copies' hashes.
    pub code: String,
    /// The wait steps on it (none: no host runs this code now).
    pub wait_steps: u32,
    /// Its process's threads, the wait steps' among them.
    pub threads: u32,
    /// Those a wait step is tied to: running its `to_thread` calls, or started by it. The rest
    /// of the process, a library's pools among them, can't be told apart.
    pub tied_threads: u32,
    /// The memory it uses.
    pub memory_bytes: u64,
    /// Hosts of this code lost since the agent started: crashes and memory kills.
    pub hosts_lost: u64,
}

/// Something wrong with a worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WarningView {
    /// What kind: `fork_server_disabled`.
    pub kind: String,
    /// The interpreter it concerns; empty if none.
    pub interpreter: String,
    /// What it means for tasks.
    pub message: String,
}

impl From<&WorkerRecord> for WorkerView {
    fn from(worker: &WorkerRecord) -> Self {
        Self {
            worker_id: worker.id.clone(),
            state: worker.state.to_string(),
            incarnation_id: worker.incarnation.clone(),
            queues: worker.queues.clone(),
            slots: worker.slots,
            running: worker.running,
            running_wait_steps: worker.running_wait_steps,
            schedr_version: worker.schedr_version.clone(),
            protocol_version: worker.protocol_version.clone(),
            log_endpoint: worker.log_endpoint.clone(),
            registered_at: worker.registered_at,
            last_heartbeat_at: worker.last_heartbeat_at,
            offline_at: worker.offline_at,
            drained: worker.drained,
            warnings: worker
                .warnings
                .iter()
                .map(|w| WarningView {
                    kind: w.kind.clone(),
                    interpreter: w.interpreter.clone(),
                    message: mask_text(&w.message),
                })
                .collect(),
            master_id: None,
            memory: None,
            watcher_slots: worker.watcher_slots,
            watcher_hosts: worker
                .watcher_hosts
                .iter()
                .map(|host| WatcherHostView {
                    code: host.code.clone(),
                    wait_steps: host.wait_steps,
                    threads: host.threads,
                    tied_threads: host.tied_threads,
                    memory_bytes: host.memory_bytes,
                    hosts_lost: host.hosts_lost,
                })
                .collect(),
        }
    }
}

/// The deployment this webserver serves, as nodes (decisions 121-123): its own, its masters
/// (leader and standbys) and its workers, each with its effective configuration, masked by the
/// node itself before it left its process (no secret in clear).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DeploymentView {
    /// The webserver answering (one of the deployment's, if it has several).
    pub webserver: NodeView,
    /// The masters heard from lately: the leader (the lease's holder) first.
    pub masters: Vec<MasterView>,
    /// Every worker the master has seen, gone ones included.
    pub workers: Vec<WorkerNodeView>,
    /// Who this request was made as, as the webserver sees it (`anonymous` without
    /// authentication; the person the web UI passed on, from the UI).
    pub user: String,
    /// The postmen fetching its outbox (decision notes 80 and 94): the page links it to each.
    #[serde(default)]
    pub postmen: Vec<PostmanSeenView>,
    /// Each copy's latest report of its postman (decision notes 90 and 94).
    #[serde(default)]
    pub postman_reports: Vec<PostmanReportView>,
    /// When its outbox's oldest message was sent; none while empty (decision note 83).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_oldest: Option<Timestamp>,
}

/// A postman fetching a deployment's outbox, as its lease says (decision note 80).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PostmanSeenView {
    /// Its id (`[postman] id`).
    pub postman: String,
    /// The copy holding its lease.
    pub holder: String,
    /// Its federation, as it said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub federation: Option<String>,
    /// Its version, as it said.
    pub version: String,
    /// When it last fetched.
    pub seen_at: Timestamp,
}

/// A copy's latest report of its postman (decision notes 90, 94 and 95).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PostmanReportView {
    /// The postman's id.
    pub postman: String,
    /// The copy that sent it.
    pub copy: String,
    /// When it came.
    pub received_at: Timestamp,
    /// The postman's federation, as the copy said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub federation: Option<String>,
    /// The postman's version.
    pub version: String,
    /// The report.
    pub report: crate::messages::PostmanReport,
}

/// A process of the deployment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct NodeView {
    /// The process (shared by a master and a worker in standalone).
    pub process_id: String,
    /// Its host.
    pub host: String,
    /// Its schedr version.
    pub schedr_version: String,
    /// Its effective configuration, masked.
    #[schema(value_type = Object)]
    pub config: serde_json::Value,
    /// What its process uses (decision 463): the webserver's now, a master's as its row last
    /// said; none when not known (no `/proc`, an older node).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<NodeUsageView>,
}

/// A schedr process's memory and CPU, and its container's (decision 463).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct NodeUsageView {
    /// Resident memory, in bytes.
    pub resident_bytes: u64,
    /// CPU time used (user and system) since it started, in seconds.
    pub cpu_seconds: f64,
    /// Its cgroup's memory now; none outside a cgroup v2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_bytes: Option<u64>,
    /// Its container's memory limit; none when unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_limit_bytes: Option<u64>,
}

impl From<schedr_model::usage::NodeUsage> for NodeUsageView {
    fn from(usage: schedr_model::usage::NodeUsage) -> Self {
        Self {
            resident_bytes: usage.resident_bytes,
            cpu_seconds: usage.cpu_seconds,
            container_bytes: usage.container_bytes,
            container_limit_bytes: usage.container_limit_bytes,
        }
    }
}

/// A worker's memory by part (decision 463), as it last said (written at most once a minute).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct WorkerUsageView {
    /// The agent's own process (in standalone the master's and the webserver's too).
    pub process: NodeUsageView,
    /// Its fork servers', together.
    pub fork_servers_bytes: u64,
    /// Its wait step hosts', together.
    pub watcher_hosts_bytes: u64,
    /// Its extensions' services', together (0 from an older worker or webserver).
    #[serde(default)]
    pub services_bytes: u64,
    /// Its running tasks', together.
    pub tasks_bytes: u64,
    /// The largest of them, largest first.
    #[serde(default)]
    pub largest_tasks: Vec<TaskMemoryView>,
}

/// A running task's memory, named.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TaskMemoryView {
    /// The attempt.
    #[schema(value_type = String)]
    pub attempt_id: WorkId,
    /// Its DAG.
    pub dag_id: String,
    /// Its run.
    #[schema(value_type = String)]
    pub run_id: RunId,
    /// Its task.
    pub task_id: String,
    /// Its map index; none for an unmapped task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_index: Option<u32>,
    /// Its memory, in bytes.
    pub bytes: u64,
}

impl From<schedr_model::usage::WorkerUsage> for WorkerUsageView {
    fn from(usage: schedr_model::usage::WorkerUsage) -> Self {
        Self {
            process: usage.process.into(),
            fork_servers_bytes: usage.fork_servers_bytes,
            watcher_hosts_bytes: usage.watcher_hosts_bytes,
            services_bytes: usage.services_bytes,
            tasks_bytes: usage.tasks_bytes,
            largest_tasks: usage
                .largest_tasks
                .into_iter()
                .map(TaskMemoryView::from)
                .collect(),
        }
    }
}

impl From<schedr_model::usage::TaskMemory> for TaskMemoryView {
    fn from(t: schedr_model::usage::TaskMemory) -> Self {
        Self {
            attempt_id: WorkId::new(t.attempt_id),
            dag_id: t.dag_id,
            run_id: RunId::new(t.run_id),
            task_id: t.task_id,
            map_index: t.map_index,
            bytes: t.bytes,
        }
    }
}

/// A problem a node has now (decision 129): shown on its node, yellow for a warning, red for
/// an error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProblemView {
    /// An error; a warning otherwise.
    pub error: bool,
    /// What it is, for people.
    pub message: String,
}

impl From<schedr_db::nodes::NodeProblem> for ProblemView {
    fn from(problem: schedr_db::nodes::NodeProblem) -> Self {
        Self {
            error: problem.error,
            message: mask_text(&problem.message),
        }
    }
}

/// A master, leading or standing by.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct MasterView {
    /// Its ID: the lease holder it takes the lease as.
    pub master_id: String,
    /// `leader` (it holds the lease) or `standby`.
    pub role: String,
    /// Where it runs, and its configuration.
    #[serde(flatten)]
    pub node: NodeView,
    /// When it started.
    pub started_at: Timestamp,
    /// When it was last heard from (it writes its row every 10 s).
    pub heard_at: Timestamp,
    /// Its problems as it last wrote them: its lease renewed late, a round failing, its
    /// command notifications failing.
    #[serde(default)]
    pub problems: Vec<ProblemView>,
}

/// A worker as a node of the deployment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct WorkerNodeView {
    /// Its ID.
    #[schema(value_type = String)]
    pub worker_id: WorkerId,
    /// `active`, `draining`, `disconnected`, `offline` or `lost`.
    pub state: String,
    /// Its schedr version.
    pub schedr_version: String,
    /// The master it registered with last; none from an older agent.
    pub master_id: Option<String>,
    /// The process it runs in; none from an older agent.
    pub process_id: Option<String>,
    /// Its effective configuration, masked; none from an older agent.
    #[schema(value_type = Option<Object>)]
    pub config: Option<serde_json::Value>,
    /// The queues it serves.
    #[serde(default)]
    pub queues: Vec<String>,
    /// Its task slots (decision 462; 0 from an older webserver).
    #[serde(default)]
    pub slots: u32,
    /// Its tasks still running, against `slots` (its wait steps apart).
    #[serde(default)]
    pub running: u32,
    /// Its watcher slots, for wait steps.
    #[serde(default)]
    pub watcher_slots: u32,
    /// Its wait steps still running, against `watcher_slots`.
    #[serde(default)]
    pub running_wait_steps: u32,
    /// What it uses, by part, as it last said (decision 463); none from an older worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<WorkerUsageView>,
    /// Its problems now: lost or offline (errors), what it reports wrong, the import errors
    /// of files it parsed (warnings).
    #[serde(default)]
    pub problems: Vec<ProblemView>,
}

impl From<schedr_db::nodes::MasterRecord> for MasterView {
    fn from(master: schedr_db::nodes::MasterRecord) -> Self {
        Self {
            master_id: master.master_id,
            role: if master.leading { "leader" } else { "standby" }.to_owned(),
            node: NodeView {
                process_id: master.process_id,
                host: master.host,
                schedr_version: master.schedr_version,
                config: master.config,
                usage: master.usage.map(NodeUsageView::from),
            },
            started_at: master.started_at,
            heard_at: master.heard_at,
            problems: master.problems.into_iter().map(ProblemView::from).collect(),
        }
    }
}

/// The workers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerList {
    /// Every worker the master has seen, in ID order.
    pub workers: Vec<WorkerView>,
}
