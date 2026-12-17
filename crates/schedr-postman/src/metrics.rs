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

/// A bus's label.
#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
pub struct BusLabel {
    /// Its name in `[[postman.buses]]`.
    pub bus: String,
}

/// A bus, and why what was read on it was dropped.
#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct DroppedLabel {
    bus: String,
    why: String,
}

/// A bus's label with why a message read on it is unverified (decision note 75).
#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
pub struct UnverifiedLabel {
    /// Its name in `[[postman.buses]]`.
    pub bus: String,
    /// `unsigned`, `unknown_key` or `bad_signature`.
    pub reason: String,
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
    undeliverable: Family<DeploymentLabel, Counter>,
    published: Family<BusLabel, Counter>,
    read: Family<BusLabel, Counter>,
    unverified: Family<UnverifiedLabel, Counter>,
    dropped: Family<DroppedLabel, Counter>,
    bus_failed: Family<BusLabel, Counter>,
    bus_waiting: Family<BusLabel, Gauge>,
    unrouted: Family<BusLabel, Counter>,
}

/// Why what was read on a bus was dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dropped {
    /// Not a message's or a Parcel's JSON.
    Unreadable,
    /// Of a kind this version doesn't know (decision note 131).
    UnknownKind,
    /// A Parcel's, unverified.
    Unverified,
    /// On a topic it isn't for: a reserved one, or another federation's.
    Misplaced,
}

impl Dropped {
    const fn label(self) -> &'static str {
        match self {
            Self::Unreadable => "unreadable",
            Self::UnknownKind => "unknown_kind",
            Self::Unverified => "unverified",
            Self::Misplaced => "misplaced",
        }
    }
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
        postman.register(
            "undeliverable",
            "Messages not delivered to a deployment because they are larger, or nest deeper, than its inbox takes",
            metrics.undeliverable.clone(),
        );
        postman.register(
            "published",
            "Messages a bus accepted from this postman (decision note 58)",
            metrics.published.clone(),
        );
        postman.register(
            "read",
            "Messages read on a bus, its own and dropped ones included",
            metrics.read.clone(),
        );
        postman.register(
            "unverified",
            "Messages read on a bus and delivered unverified, by why: unsigned, unknown_key, bad_signature (decision notes 75, 87)",
            metrics.unverified.clone(),
        );
        postman.register(
            "bus_dropped",
            "What was read on a bus and dropped, by why: unreadable (not a message or a Parcel), unknown_kind (of a newer version), unverified (a Parcel), misplaced (on a topic it isn't for) (decision notes 73 and 131)",
            metrics.dropped.clone(),
        );
        postman.register(
            "bus_failed",
            "Calls on a bus that failed: publishing, reading, listening or committing",
            metrics.bus_failed.clone(),
        );
        postman.register(
            "unrouted",
            "Messages a bus accepted that no reader took (RabbitMQ, no queue bound): gone (decision note 92)",
            metrics.unrouted.clone(),
        );
        postman.register(
            "bus_waiting",
            "Messages read on a bus waiting for a listening deployment to take them, the bus's commit held meanwhile (decision note 88)",
            metrics.bus_waiting.clone(),
        );
        metrics
    }

    pub(crate) fn undeliverable(&self, deployment: &str) {
        self.undeliverable.get_or_create(&label(deployment)).inc();
    }

    /// How many messages weren't delivered to `deployment` for their size or depth.
    #[must_use]
    pub fn undeliverable_count(&self, deployment: &str) -> u64 {
        self.undeliverable.get_or_create(&label(deployment)).get()
    }

    pub(crate) fn published(&self, bus: &str) {
        self.published.get_or_create(&bus_label(bus)).inc();
    }

    pub(crate) fn read(&self, bus: &str, count: usize) {
        self.read
            .get_or_create(&bus_label(bus))
            .inc_by(u64::try_from(count).unwrap_or(u64::MAX));
    }

    pub(crate) fn unverified(&self, bus: &str, reason: &str) {
        self.unverified
            .get_or_create(&UnverifiedLabel {
                bus: bus.to_owned(),
                reason: reason.to_owned(),
            })
            .inc();
    }

    pub(crate) fn dropped(&self, bus: &str, why: Dropped) {
        let label = DroppedLabel {
            bus: bus.to_owned(),
            why: why.label().to_owned(),
        };
        self.dropped.get_or_create(&label).inc();
    }

    pub(crate) fn unrouted(&self, bus: &str) {
        self.unrouted.get_or_create(&bus_label(bus)).inc();
    }

    /// How many messages and Parcels read on `bus` were dropped for `why`.
    #[cfg(test)]
    pub(crate) fn dropped_count(&self, bus: &str, why: Dropped) -> u64 {
        let label = DroppedLabel {
            bus: bus.to_owned(),
            why: why.label().to_owned(),
        };
        self.dropped.get_or_create(&label).get()
    }

    /// How many messages published on `bus` no reader took.
    #[must_use]
    pub fn unrouted_count(&self, bus: &str) -> u64 {
        self.unrouted.get_or_create(&bus_label(bus)).get()
    }

    pub(crate) fn bus_failed(&self, bus: &str) {
        self.bus_failed.get_or_create(&bus_label(bus)).inc();
    }

    pub(crate) fn bus_waiting(&self, bus: &str, waiting: usize) {
        self.bus_waiting
            .get_or_create(&bus_label(bus))
            .set(i64::try_from(waiting).unwrap_or(i64::MAX));
    }

    /// How many messages `bus` accepted.
    #[must_use]
    pub fn published_count(&self, bus: &str) -> u64 {
        self.published.get_or_create(&bus_label(bus)).get()
    }

    /// How many messages read on `bus` were unverified for `reason`.
    #[must_use]
    pub fn unverified_count(&self, bus: &str, reason: &str) -> u64 {
        self.unverified
            .get_or_create(&UnverifiedLabel {
                bus: bus.to_owned(),
                reason: reason.to_owned(),
            })
            .get()
    }

    /// How many messages read on `bus` wait, as the gauge says.
    #[must_use]
    pub fn bus_waiting_now(&self, bus: &str) -> i64 {
        self.bus_waiting.get_or_create(&bus_label(bus)).get()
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

fn bus_label(bus: &str) -> BusLabel {
    BusLabel {
        bus: bus.to_owned(),
    }
}
