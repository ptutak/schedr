//! The webserver's metrics (see archive/PROJECT.md, Observability), registered in the process's
//! registry and served on the ops port: requests by route template (never a raw path, which
//! holds IDs) and status, and why the log proxy couldn't serve a log.

use axum::extract::{MatchedPath, Request, State};
use axum::middleware::Next;
use axum::response::Response;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::registry::Registry;
use schedr_model::metric_doc::{MetricDoc, MetricKind};

use crate::state::ApiState;

#[cfg(test)]
mod tests;

const HTTP_REQUESTS: MetricDoc = MetricDoc {
    name: "http_requests",
    kind: MetricKind::Counter,
    labels: &["route", "status"],
    help: "Requests to the REST API, by route template and status",
};
const LOG_PROXY_ERRORS: MetricDoc = MetricDoc {
    name: "log_proxy_errors",
    kind: MetricKind::Counter,
    labels: &["kind"],
    help: "Logs the webserver couldn't read from a worker, by why",
};

const INBOX_DROPPED: MetricDoc = MetricDoc {
    name: "inbox_dropped",
    kind: MetricKind::Counter,
    labels: &["reason"],
    help: "Messages the inbox didn't keep, by why: refused (not an event this deployment \
           takes), unaccepted (no DAG takes it), pushed_out (past [messages] inbox_per_sender)",
};

/// The webserver's metrics, as registered (under `schedr_`).
pub const METRICS: &[MetricDoc] = &[HTTP_REQUESTS, LOG_PROXY_ERRORS, INBOX_DROPPED];

/// A request's route template and its answer's status.
#[derive(Debug, Clone, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct RequestLabels {
    /// The route template, e.g. `/api/v1/runs/{run_id}`; `unmatched` for a path no route has.
    pub route: String,
    /// The HTTP status.
    pub status: u16,
}

/// Why a log couldn't be served.
#[derive(Debug, Clone, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct LogErrorLabels {
    /// `missing`, `stale_address`, `unreachable`, `worker_gone` or `no_endpoint`.
    pub kind: String,
}

/// Why the inbox didn't keep a message.
#[derive(Debug, Clone, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct DroppedLabels {
    /// `refused`, `unaccepted` or `pushed_out`.
    pub reason: String,
}

/// The webserver's metrics (cheap to clone; clones share them).
#[derive(Debug, Clone, Default)]
pub struct ApiMetrics {
    /// Requests by route template and status.
    pub requests: Family<RequestLabels, Counter>,
    /// Logs the proxy couldn't serve, by why.
    pub log_errors: Family<LogErrorLabels, Counter>,
    /// Messages the inbox didn't keep, by why (decision notes 54 and 58).
    pub inbox_dropped: Family<DroppedLabels, Counter>,
    /// When the inbox last warned of messages pushed out, in seconds since the epoch: once a
    /// minute at most (decision note 58).
    pub pushed_out_warned: std::sync::Arc<std::sync::atomic::AtomicI64>,
}

impl ApiMetrics {
    /// Registers every metric in `registry` (names get the `schedr_` prefix there), as
    /// [`METRICS`] describes them.
    pub fn register(&self, registry: &mut Registry) {
        let r = registry;
        r.register(
            HTTP_REQUESTS.name,
            HTTP_REQUESTS.help,
            self.requests.clone(),
        );
        r.register(
            LOG_PROXY_ERRORS.name,
            LOG_PROXY_ERRORS.help,
            self.log_errors.clone(),
        );
        r.register(
            INBOX_DROPPED.name,
            INBOX_DROPPED.help,
            self.inbox_dropped.clone(),
        );
    }

    /// Counts `count` messages the inbox didn't keep for `reason`.
    pub fn inbox_dropped(&self, reason: &str, count: u64) {
        if count > 0 {
            self.inbox_dropped
                .get_or_create(&DroppedLabels {
                    reason: reason.to_owned(),
                })
                .inc_by(count);
        }
    }

    /// Whether to warn now, at `now` (seconds since the epoch), of messages pushed out: once a
    /// minute at most.
    #[must_use]
    pub fn warn_pushed_out(&self, now: i64) -> bool {
        use std::sync::atomic::Ordering;
        let last = self.pushed_out_warned.load(Ordering::Relaxed);
        now - last >= 60
            && self
                .pushed_out_warned
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }

    /// Counts a log the proxy couldn't serve.
    pub fn log_error(&self, kind: &str) {
        self.log_errors
            .get_or_create(&LogErrorLabels {
                kind: kind.to_owned(),
            })
            .inc();
    }
}

/// Middleware counting each request by its route template and status, those the version check
/// refuses included.
pub async fn count_requests(
    State(state): State<ApiState>,
    request: Request,
    next: Next,
) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or("unmatched", MatchedPath::as_str)
        .to_owned();
    let response = next.run(request).await;
    state
        .metrics
        .requests
        .get_or_create(&RequestLabels {
            route,
            status: response.status().as_u16(),
        })
        .inc();
    response
}
