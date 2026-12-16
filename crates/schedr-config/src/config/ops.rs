//! `[ops]`, `[mapping]` and `[backfill]`.

use super::{Deserialize, IpAddr, Ipv4Addr, JsonSchema, Serialize};

/// `[ops]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct OpsSection {
    /// The address the ops port listens on (all interfaces by default; `schedr standalone`
    /// uses its `--listen` address, else 127.0.0.1).
    pub bind: IpAddr,
    /// The plain-HTTP port for `/healthz`, `/readyz` and `/metrics`.
    pub port: u16,
}

impl Default for OpsSection {
    /// Port 8090 of every interface and a 2 minute loop stall timeout.
    fn default() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            port: 8090,
        }
    }
}

/// `[mapping]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct MappingSection {
    /// The most instances a mapped task may have in a run; more fail the task, saying so
    /// (like Airflow's `max_map_length`). At least 1.
    pub max_instances: u32,
}

impl Default for MappingSection {
    /// 1024 instances.
    fn default() -> Self {
        Self {
            max_instances: 1024,
        }
    }
}

/// `[backfill]`: backfills, a run per fire time of a range (`schedr runs backfill`, decisions
/// 363, 400-404).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct BackfillSection {
    /// The most fire times one backfill's range may have, those already run included (so
    /// it is also the most runs it creates); a bigger range is refused, saying to split it.
    /// At least 1.
    pub max_runs: u32,
}

impl Default for BackfillSection {
    /// 1000 runs: a year of a daily DAG, a month of an hourly one.
    fn default() -> Self {
        Self { max_runs: 1000 }
    }
}
