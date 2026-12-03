//! The postman's metrics, served on its ops port's `/metrics`.

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

/// A deployment's label.
#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
pub struct DeploymentLabel {
    /// Its name in `[[postman.deployments]]`.
    pub deployment: String,
}

/// An event name's label.
#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
pub struct NameLabel {
    /// The message's event name.
    pub name: String,
}

/// The postman's counters and gauges.
#[derive(Debug, Clone, Default)]
pub struct Metrics {
    delivered: Family<DeploymentLabel, Counter>,
    refused: Family<DeploymentLabel, Counter>,
    fetch_failed: Family<DeploymentLabel, Counter>,
    left_out: Family<DeploymentLabel, Gauge>,
    down_seconds: Family<DeploymentLabel, Gauge>,
    unheard: Family<NameLabel, Counter>,
}

impl Metrics {
    /// The metrics, registered in `registry` under `schedr_postman_`.
    #[must_use]
    pub fn registered(registry: &mut Registry) -> Self {
        let metrics = Self::default();
        let postman = registry.sub_registry_with_prefix("schedr_postman");
        postman.register(
            "delivered",
            "Messages delivered to a deployment's inbox",
            metrics.delivered.clone(),
        );
        postman.register(
            "refused",
            "Deliveries a deployment refused (decision note 70)",
            metrics.refused.clone(),
        );
        postman.register(
            "fetch_failed",
            "Fetches of a deployment's outbox that failed",
            metrics.fetch_failed.clone(),
        );
        postman.register(
            "left_out",
            "1 while a deployment is left out of destinations, after refusals or silences in a row (decision notes 70, 84)",
            metrics.left_out.clone(),
        );
        postman.register(
            "down_seconds",
            "How long a deployment has been down: it can't be reached, its outbox can't be fetched, or its last delivery was refused; 0 once each works again (decision notes 83, 84)",
            metrics.down_seconds.clone(),
        );
        postman.register(
            "unheard",
            "Messages no deployment listened to, acked and gone (decision note 68), by name",
            metrics.unheard.clone(),
        );
        metrics
    }

    pub(crate) fn delivered(&self, deployment: &str, count: usize) {
        self.delivered
            .get_or_create(&label(deployment))
            .inc_by(u64::try_from(count).unwrap_or(u64::MAX));
    }

    pub(crate) fn refused(&self, deployment: &str) {
        self.refused.get_or_create(&label(deployment)).inc();
    }

    pub(crate) fn fetch_failed(&self, deployment: &str) {
        self.fetch_failed.get_or_create(&label(deployment)).inc();
    }

    pub(crate) fn left_out(&self, deployment: &str, out: bool) {
        self.left_out
            .get_or_create(&label(deployment))
            .set(i64::from(out));
    }

    pub(crate) fn down_for(&self, deployment: &str, down: std::time::Duration) {
        self.down_seconds
            .get_or_create(&label(deployment))
            .set(i64::try_from(down.as_secs()).unwrap_or(i64::MAX));
    }

    /// How long `deployment` has been down, as the gauge says, in seconds.
    #[must_use]
    pub fn down_seconds_now(&self, deployment: &str) -> i64 {
        self.down_seconds.get_or_create(&label(deployment)).get()
    }

    pub(crate) fn unheard(&self, name: &str) {
        self.unheard
            .get_or_create(&NameLabel {
                name: name.to_owned(),
            })
            .inc();
    }

    /// Whether `deployment` is left out now, as the gauge says.
    #[must_use]
    pub fn left_out_now(&self, deployment: &str) -> i64 {
        self.left_out.get_or_create(&label(deployment)).get()
    }

    /// How many messages of `name` no deployment listened to.
    #[must_use]
    pub fn unheard_count(&self, name: &str) -> u64 {
        self.unheard
            .get_or_create(&NameLabel {
                name: name.to_owned(),
            })
            .get()
    }
}

fn label(deployment: &str) -> DeploymentLabel {
    DeploymentLabel {
        deployment: deployment.to_owned(),
    }
}
