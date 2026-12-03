use pretty_assertions::assert_eq;
use prometheus_client::encoding::text::encode;
use schedr_model::metric_doc::scrape_mismatches;

use super::*;

#[test]
fn log_errors_are_counted_by_kind() {
    let metrics = ApiMetrics::default();
    let mut registry = Registry::with_prefix("schedr");
    metrics.register(&mut registry);
    metrics.log_error("unreachable");
    metrics.log_error("unreachable");
    let mut out = String::new();
    encode(&mut out, &registry).unwrap();
    assert!(
        out.contains("schedr_log_proxy_errors_total{kind=\"unreachable\"} 2"),
        "{out}"
    );
}

#[test]
fn every_metric_is_registered_as_documented() {
    let metrics = ApiMetrics::default();
    let mut registry = Registry::with_prefix("schedr");
    metrics.register(&mut registry);
    metrics.log_error("missing");
    metrics.inbox_dropped("unaccepted", 2);
    metrics
        .requests
        .get_or_create(&RequestLabels {
            route: "/api/v1/dags".to_owned(),
            status: 200,
        })
        .inc();
    let mut out = String::new();
    encode(&mut out, &registry).unwrap();
    assert_eq!(
        scrape_mismatches(&out, Some("schedr"), METRICS),
        Vec::<String>::new(),
        "{out}"
    );
}

/// Decision note 58: the inbox warns of messages pushed out once a minute at most.
#[test]
fn the_pushed_out_warning_comes_once_a_minute_at_most() {
    let metrics = ApiMetrics::default();
    assert!(metrics.warn_pushed_out(1_000));
    assert!(!metrics.warn_pushed_out(1_030));
    assert!(metrics.warn_pushed_out(1_060));
    metrics.inbox_dropped("pushed_out", 0);
    assert!(
        metrics
            .inbox_dropped
            .get(&DroppedLabels {
                reason: "pushed_out".to_owned()
            })
            .is_none(),
        "nothing to count"
    );
}
