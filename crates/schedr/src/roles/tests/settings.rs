//! Tests of the settings built from the configuration.

use pretty_assertions::assert_eq;

use super::*;
use crate::roles::WorkerOf;

#[test]
fn the_master_settings_come_from_the_config() {
    let mut config = config();
    config.timings.lease_timeout = Duration::from_secs(90);
    config.grpc.max_message_size = 16 << 20;
    let settings = master_settings(&config);
    assert_eq!(settings.dispatch.lease_timeout, Duration::from_secs(90));
    assert_eq!(settings.max_message_size, 16 << 20);
    assert_eq!(settings.heartbeat_interval, Duration::from_secs(10));
    assert_eq!(settings.parse_job_timeout, Duration::from_mins(10));
    // Decision 529's wait, a hidden timing (agy's review of M5.3d: never checked).
    assert_eq!(settings.dispatch.unoffered_wait, Duration::from_mins(10));
}

#[test]
fn the_data_directory_is_configured_or_under_xdg_or_home() {
    let mut configured = config();
    configured.worker.data_dir = Some(PathBuf::from("/srv/schedr"));
    assert_eq!(
        data_dir(&configured, &env(&[])).unwrap(),
        PathBuf::from("/srv/schedr")
    );
    assert_eq!(
        data_dir(&config(), &env(&[("XDG_DATA_HOME", "/x"), ("HOME", "/h")])).unwrap(),
        PathBuf::from("/x/schedr")
    );
    assert_eq!(
        data_dir(&config(), &env(&[("HOME", "/h")])).unwrap(),
        PathBuf::from("/h/.local/share/schedr")
    );
    let error = data_dir(&config(), &env(&[])).unwrap_err();
    assert!(error.to_string().contains("no data directory"), "{error}");
}

#[test]
fn agent_settings_name_the_worker_and_its_interpreter() {
    let mut config = config();
    config.worker.slots = 4;
    let agent = agent_settings(
        &config,
        &env(&[("HOSTNAME", "pod-1")]),
        Path::new("/d"),
        WORKER_RESERVE,
    )
    .unwrap();
    assert_eq!(agent.worker_id, "pod-1");
    assert_eq!(agent.slots, 4);
    assert_eq!(agent.setup.python, PathBuf::from("/usr/bin/python3"));
    assert_eq!(agent.setup.log_dir, PathBuf::from("/d/logs/pod-1"));
    assert_eq!(agent.journal_dir, PathBuf::from("/d/journal/pod-1"));
    for (id, dir) in [
        ("../etl/w 1", "%2E.%2Fetl%2Fw%201"),
        ("pod:1", "pod%3A1"),
        ("pod_1", "pod_1"),
        ("pod%3A1", "pod%253A1"),
        ("", "%"),
    ] {
        config.worker.id = Some(id.to_owned());
        let agent = agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE).unwrap();
        assert_eq!(agent.journal_dir, Path::new("/d/journal").join(dir), "{id}");
    }
    config.worker.id = None;
    assert_eq!(
        agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE)
            .unwrap()
            .worker_id,
        "localhost"
    );
    config.dags.interpreter = "etl-venv".to_owned();
    let error = agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the DAG interpreter `etl-venv` isn't defined"),
        "{error}"
    );
}

#[test]
fn the_log_endpoint_is_the_log_address_or_the_host_name() {
    let mut config = config();
    let env = env(&[("HOSTNAME", "pod-1")]);
    assert_eq!(
        log_endpoint(&config, &env, true, 8081),
        "https://pod-1:8081"
    );
    assert_eq!(
        log_endpoint(&config, &BTreeMap::new(), false, 8081),
        "http://localhost:8081"
    );
    config.worker.log_address = Some("w-0.schedr-worker.etl.svc.cluster.local".to_owned());
    assert_eq!(
        log_endpoint(&config, &env, true, 9000),
        "https://w-0.schedr-worker.etl.svc.cluster.local:9000"
    );
    config.worker.log_address = Some("fd00::7".to_owned());
    assert_eq!(
        log_endpoint(&config, &env, false, 8081),
        "http://[fd00::7]:8081"
    );
}

#[test]
fn log_retention_comes_from_the_config() {
    let mut config = config();
    config.worker.log_max_size = Some(1 << 30);
    assert_eq!(
        log_retention(&config),
        LogRetention {
            max_age: Duration::from_hours(720),
            max_size: Some(1 << 30),
        }
    );
}

#[test]
fn the_memory_watch_takes_the_configured_budget_or_shares_the_limit() {
    let mut config = config();
    let watch = memory_watch(&config, Some(4 << 30), WORKER_RESERVE);
    let limit: u64 = 4 << 30;
    assert_eq!(watch.budget, Some((limit - limit / 100 * 10) / 2));
    assert_eq!(watch.interval, Duration::from_secs(1));
    assert_eq!(memory_watch(&config, None, WORKER_RESERVE).budget, None);
    // Standalone keeps a quarter for its master and API; `memory_reserve` overrides either.
    let standalone = memory_watch(&config, Some(limit), STANDALONE_RESERVE);
    assert_eq!(standalone.budget, Some((limit - limit / 100 * 25) / 2));
    config.worker.memory_reserve = Some(MemoryReserve::Size(1 << 30));
    let reserved = memory_watch(&config, Some(limit), STANDALONE_RESERVE);
    assert_eq!(reserved.budget, Some((limit - (1 << 30)) / 2));
    config.worker.memory_reserve = Some(MemoryReserve::Percent(50));
    let half = memory_watch(&config, Some(limit), WORKER_RESERVE);
    assert_eq!(half.budget, Some((limit - limit / 100 * 50) / 2));
    config.worker.memory_reserve = None;
    config.worker.memory_budget = Some(100 << 20);
    config.timings.memory_check_interval = Duration::from_millis(200);
    let watch = memory_watch(&config, None, WORKER_RESERVE);
    assert_eq!(
        (watch.budget, watch.interval),
        (Some(100 << 20), Duration::from_millis(200))
    );
    assert_eq!(memory_text(&watch), "memory budget 100 MiB per task");
    assert_eq!(
        memory_text(&MemoryWatch::default()),
        "no memory limit found: task memory is measured, never limited"
    );
}

#[test]
fn a_tiny_budget_is_refused() {
    let mut config = config();
    config.worker.memory_budget = Some(1 << 10);
    let error = agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE)
        .unwrap_err()
        .to_string();
    assert_eq!(
        error,
        "[worker] memory_budget 1 KiB is too small for any task: give at least 16 MiB"
    );
}

#[test]
fn the_connection_test_timeout_must_be_one_the_api_accepts() {
    let mut config = config();
    config.webserver.connection_test_timeout = Duration::from_hours(1);
    check_timeouts(&config).unwrap();
    for refused in [
        Duration::ZERO,
        Duration::from_micros(500),
        Duration::from_hours(2),
    ] {
        config.webserver.connection_test_timeout = refused;
        let error = check_timeouts(&config).unwrap_err().to_string();
        assert!(
            error.starts_with("[webserver] connection_test_timeout"),
            "{error}"
        );
    }
}

#[test]
fn the_query_timeout_must_be_shorter_than_the_loop_stall_timeout() {
    let mut config = config();
    assert!(check_timeouts(&config).is_ok());
    config.timings.query_timeout = Duration::from_mins(3);
    assert_eq!(
        check_timeouts(&config).unwrap_err().to_string(),
        "query_timeout (180 s) must be at least 1 ms and shorter than loop_stall_timeout (120 s)"
    );
    config.timings.query_timeout = Duration::ZERO;
    assert!(check_timeouts(&config).is_err());
    config.timings.query_timeout = Duration::from_micros(500);
    assert!(check_timeouts(&config).is_err());
}

#[test]
fn the_lease_period_must_be_shorter_than_the_loop_stall_timeout() {
    let mut config = config();
    config.timings.lease_period = Duration::from_mins(2);
    assert_eq!(
        check_timeouts(&config).unwrap_err().to_string(),
        "the master's lease (120 s) must be at least three query_timeout (10 s) and shorter than \
         loop_stall_timeout (120 s)"
    );
    config.timings.lease_period = Duration::from_secs(30);
    assert!(check_timeouts(&config).is_ok());
}

#[test]
fn the_lease_period_must_fit_three_query_timeouts() {
    // A renewal, limited by the query limit, must fit a third of the period.
    let mut config = config();
    config.timings.lease_period = Duration::from_secs(29);
    assert!(check_timeouts(&config).is_err());
    config.timings.query_timeout = Duration::from_millis(300);
    config.timings.lease_period = Duration::from_millis(900);
    assert!(check_timeouts(&config).is_ok());
}

#[test]
fn the_fixed_timings_defaults_are_each_crates_own() {
    let config = Config::default();
    assert_eq!(
        worker_timeouts(&config),
        schedr_agent::attempt::WorkerTimeouts::default()
    );
    assert_eq!(
        master_settings(&config).timings,
        schedr_master::core::MasterTimings::default()
    );
    assert_eq!(
        ui_timings(&config.timings, &config.limits),
        schedr_ui::live::UiTimings::default()
    );
    assert_eq!(
        auth_timings(&config.timings, &config.limits),
        schedr_api::auth::AuthTimings::default()
    );
    let api = ApiTimings::of(&config);
    assert_eq!(api.api.events, schedr_api::events::EventTimings::default());
    assert_eq!(api.requests_grace, REQUESTS_GRACE);
    assert_eq!(api.accept_retry, schedr_tls::incoming::ACCEPT_RETRY);
    assert_eq!(config.timings.schema_retry, SCHEMA_RETRY);
    assert_eq!(config.timings.node_heartbeat, crate::node::MASTER_HEARTBEAT);
}

#[test]
fn a_hidden_timing_reaches_what_uses_it() {
    let mut config = Config::default();
    let timings = &mut config.timings;
    timings.fork_backoff_max = Duration::from_secs(1001);
    timings.orphan_kill_wait = Duration::from_secs(1002);
    timings.worker_alive_interval = Duration::from_secs(1003);
    timings.master_alive_interval = Duration::from_secs(1004);
    timings.parse_retry_max = Duration::from_secs(1005);
    timings.ui_coalesce = Duration::from_secs(1006);
    timings.auth_remembered = Duration::from_secs(1007);
    timings.events_keep_alive = Duration::from_secs(1008);
    let worker = worker_timeouts(&config);
    assert_eq!(worker.fork_backoff.max, Duration::from_secs(1001));
    assert_eq!(worker.orphan.kill_wait, Duration::from_secs(1002));
    assert_eq!(worker.alive, Duration::from_secs(1003));
    let master = master_settings(&config).timings;
    assert_eq!(master.alive, Duration::from_secs(1004));
    assert_eq!(master.parse_retry_max, Duration::from_secs(1005));
    assert_eq!(
        ui_timings(&config.timings, &config.limits).coalesce,
        Duration::from_secs(1006)
    );
    assert_eq!(
        auth_timings(&config.timings, &config.limits).remembered,
        Duration::from_secs(1007)
    );
    assert_eq!(
        ApiTimings::of(&config).api.events.keep_alive,
        Duration::from_secs(1008)
    );
}

#[test]
fn a_webhook_header_s_variable_must_be_set_and_its_body_valid() {
    let mut config = config();
    config.notifications.channels.insert(
        "ops".to_owned(),
        schedr_config::config::ChannelConfig {
            kind: schedr_config::config::ChannelKind::Webhook,
            url: Some("https://hooks.example.com/x".to_owned()),
            headers_env: BTreeMap::from([("Authorization".to_owned(), "OPS_TOKEN".to_owned())]),
            body: Some(serde_json::json!({"text": "{dag} {event}"})),
            to: Vec::new(),
        },
    );
    let missing = master_outbox(&config, &BTreeMap::new()).unwrap_err();
    assert!(
        missing.to_string().contains("OPS_TOKEN, which isn't set"),
        "{missing}"
    );
    let env = BTreeMap::from([("OPS_TOKEN".to_owned(), "Bearer t".to_owned())]);
    let outbox = master_outbox(&config, &env).unwrap();
    assert_eq!(
        outbox.settings.servers["ops"].headers,
        vec![("Authorization".to_owned(), "Bearer t".to_owned())]
    );
    config.notifications.channels.get_mut("ops").unwrap().body =
        Some(serde_json::json!({"text": "{dgа}"}));
    let bad = master_outbox(&config, &env).unwrap_err();
    assert!(
        bad.to_string()
            .contains("[notifications.channels.ops] body: ")
            && bad.to_string().contains("unknown placeholder"),
        "{bad}"
    );
}

#[test]
fn an_unreadable_ca_file_stops_the_master() {
    let mut config = config();
    config.notifications.ca_file = Some("/nonexistent/ca.pem".into());
    let error = master_outbox(&config, &BTreeMap::new()).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("[notifications] ca_file: can't read `/nonexistent/ca.pem`"),
        "{error}"
    );
}

/// D476, and Grok's M5.1b2 review: a worker or standalone without DAG or script roots warns;
/// building agent settings alone doesn't, as `dags check` and `dags test` do that (a fork
/// server's) for a path that isn't among the roots.
#[test]
fn only_a_worker_without_dag_directories_warns() {
    let mut config = config();
    let settings = warnings_of(|| {
        agent_settings(&config, &env(&[]), Path::new("/d"), WORKER_RESERVE).unwrap();
    });
    assert_eq!(settings, "");
    let warned = warnings_of(|| assert!(warn_without_dag_roots(&config, WorkerOf::WorkerRole)));
    assert!(warned.contains("no DAG directories"), "{warned}");
    assert!(
        !warned.contains("--dag-path"),
        "a worker has no such option: {warned}"
    );
    let standalone = warnings_of(|| assert!(warn_without_dag_roots(&config, WorkerOf::Standalone)));
    assert!(
        standalone.contains("`--dag-path .` in their folder"),
        "{standalone}"
    );
    config.script_roots = vec![schedr_config::roots::Root {
        name: "jobs".to_owned(),
        path: PathBuf::from("/jobs"),
        only: None,
    }];
    let silent = warnings_of(|| assert!(!warn_without_dag_roots(&config, WorkerOf::Standalone)));
    assert_eq!(silent, "");
}

/// Decision 493: the hidden settings' defaults are the constants they replaced, so a deployment
/// setting none of them runs as before.
#[test]
fn the_hidden_settings_defaults_are_the_constants_they_replaced() {
    let config = schedr_config::load(None, &BTreeMap::new(), &[]).unwrap();
    let master = master_settings(&config);
    let defaults = schedr_master::core::Settings::default();
    assert_eq!(master.rounds, schedr_master::core::RoundLimits::default());
    assert_eq!(
        (
            master.for_future_tolerance,
            master.dispatch.code_retry_delay,
            master.failed_group_messages_per_turn,
            master.worker_stream_buffer,
        ),
        (
            defaults.for_future_tolerance,
            defaults.dispatch.code_retry_delay,
            defaults.failed_group_messages_per_turn,
            defaults.worker_stream_buffer,
        )
    );
    assert_eq!(
        master.samples,
        schedr_master::samples::SampleSettings::default()
    );
    let api = ApiTimings::of(&config);
    assert_eq!(api.api.limits, schedr_api::state::ApiLimits::default());
    assert_eq!(
        api.api.cache,
        schedr_api::series::cache::CacheLimits::default()
    );
    assert_eq!(api.command_wait, schedr_client::WAIT_TIMEOUT);
    assert_eq!(
        (api.api.events.backlog, api.api.events.changes_rows),
        (
            schedr_api::events::EventTimings::default().backlog,
            schedr_db::changes::POLL_ROWS
        )
    );
    assert_eq!(
        worker_timeouts(&config),
        schedr_agent::attempt::WorkerTimeouts::default()
    );
    assert_eq!(client_timeouts(&config), schedr_client::Timeouts::default());
    assert_eq!(
        ui_timings(&config.timings, &config.limits),
        schedr_ui::live::UiTimings::default()
    );
    assert_eq!(
        auth_timings(&config.timings, &config.limits),
        schedr_api::auth::AuthTimings::default()
    );
    assert_eq!(
        master_outbox(&config, &BTreeMap::new()).unwrap().per_pass,
        schedr_master::notifications::sender::BATCH
    );
    assert_eq!(
        (
            config.timings.node_row_kept,
            config.timings.dags_test_run_timeout,
            config.limits.tls_handshakes_at_once,
            config.limits.dag_versions_cached,
        ),
        (
            schedr_db::nodes::MASTER_ROW_KEPT.unsigned_abs(),
            crate::local::TEST_RUN_TIMEOUT,
            schedr_tls::incoming::MAX_HANDSHAKES,
            4096,
        )
    );
}

/// Decision 493: each hidden setting reaches what the roles are built from.
#[test]
#[expect(clippy::too_many_lines, reason = "a check for each role's settings")]
fn the_hidden_settings_reach_the_roles() {
    let vars = [
        ("SCHEDR_HIDDEN__MASTER__ASSIGNMENTS_PER_ROUND", "11"),
        ("SCHEDR_HIDDEN__CLIENT__STREAM_IDLE", "91s"),
        ("SCHEDR_HIDDEN__WORKER__REGISTER_TIMEOUT", "92s"),
        ("SCHEDR_HIDDEN__WORKER__UNANSWERED_TIMEOUT", "93s"),
        ("SCHEDR_HIDDEN__MASTER__EXPIRIES_PER_ROUND", "12"),
        ("SCHEDR_HIDDEN__MASTER__WAITING_REASONS_PER_ROUND", "13"),
        ("SCHEDR_HIDDEN__MASTER__PENDING_REASONS_PER_ROUND", "14"),
        ("SCHEDR_HIDDEN__MASTER__COMMANDS_PER_ROUND", "15"),
        ("SCHEDR_HIDDEN__MASTER__SCHEDULED_RUNS_PER_ROUND", "16"),
        ("SCHEDR_HIDDEN__MASTER__STARTED_INSTANCES_PER_ROUND", "17"),
        ("SCHEDR_HIDDEN__MASTER__RETRIES_PER_ROUND", "18"),
        ("SCHEDR_HIDDEN__MASTER__RUNS_PER_PLANNING_PASS", "19"),
        ("SCHEDR_HIDDEN__MASTER__RUN_OF_RUNS_PER_PASS", "20"),
        (
            "SCHEDR_HIDDEN__MASTER__FAILED_GROUP_MESSAGES_PER_TURN",
            "21",
        ),
        ("SCHEDR_HIDDEN__MASTER__WORKER_STREAM_BUFFER", "22"),
        ("SCHEDR_HIDDEN__MASTER__NOTIFICATIONS_PER_PASS", "23"),
        ("SCHEDR_HIDDEN__MASTER__FOR_FUTURE_TOLERANCE", "24s"),
        ("SCHEDR_HIDDEN__MASTER__CODE_RETRY_DELAY", "25s"),
        ("SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE", "26s"),
        ("SCHEDR_HIDDEN__MASTER__NODE_HEARTBEAT", "27s"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_FINAL_AFTER", "28m"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_CACHE_KEYS", "29"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_CACHE_BUCKETS", "30"),
        ("SCHEDR_HIDDEN__WEBSERVER__MEMORY_PEAKS_WINDOW", "31h"),
        ("SCHEDR_HIDDEN__WEBSERVER__MEMORY_PEAKS_RUNS", "32"),
        ("SCHEDR_HIDDEN__EVENTS__FUTURE_TOLERANCE", "33s"),
        ("SCHEDR_HIDDEN__WEBSERVER__EVENTS_BACKLOG", "34"),
        ("SCHEDR_HIDDEN__WEBSERVER__AUTH_REMEMBERED_MAX", "35"),
        ("SCHEDR_HIDDEN__DATABASE__CHANGES_POLL_ROWS", "36"),
        ("SCHEDR_HIDDEN__UI__EVENTS_BACKLOG", "37"),
        ("SCHEDR_HIDDEN__CLIENT__CONNECT_TIMEOUT", "38s"),
        ("SCHEDR_HIDDEN__CLIENT__REQUEST_TIMEOUT", "39s"),
        ("SCHEDR_HIDDEN__CLIENT__COMMAND_WAIT", "40s"),
        ("SCHEDR_HIDDEN__WORKER__RESULTS_PER_JOURNAL_GROUP", "41"),
        ("SCHEDR_HIDDEN__WORKER__STARTS_PER_JOURNAL_GROUP", "42"),
        ("SCHEDR_HIDDEN__WORKER__RESULT_RESENDS", "43"),
        ("SCHEDR_HIDDEN__WORKER__RESULT_RESEND_GAP_MAX", "44"),
        ("SCHEDR_HIDDEN__WORKER__UNACKED_MESSAGES_KEPT", "45"),
        ("SCHEDR_HIDDEN__WORKER__UNSENT_CONNECTION_ANSWERS", "46"),
        ("SCHEDR_HIDDEN__WORKER__TASK_CONNECTIONS_OPEN", "47"),
        ("SCHEDR_HIDDEN__WORKER__WATCHER_LOG_BACKLOG", "48"),
        ("SCHEDR_HIDDEN__WORKER__EXTENSION_REPORTS_PER_SECOND", "50"),
        ("SCHEDR_HIDDEN__WORKER__EXTENSION_REPORTS_AT_ONCE", "51"),
        ("SCHEDR_HIDDEN__WORKER__EXTENSION_EVENTS_PENDING", "52"),
        ("SCHEDR_HIDDEN__MASTER__EXTENSION_EVENTS_KEPT", "53"),
        ("SCHEDR_HIDDEN__MASTER__TRIGGER_RUNS_KEPT", "54"),
        ("SCHEDR_HIDDEN__MASTER__SAMPLE_INTERVAL", "49s"),
    ];
    let env: BTreeMap<String, String> = vars
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    let config = schedr_config::load(None, &env, &[]).unwrap();
    let master = master_settings(&config);
    let r = master.rounds;
    assert_eq!(
        (
            [
                r.assignments,
                r.expiries,
                r.waiting_reasons,
                r.pending_reasons
            ],
            [
                r.scheduled_runs,
                r.started_instances,
                r.retries,
                r.planning_pass_runs
            ],
            (r.commands, r.run_of_runs),
        ),
        ([11, 12, 13, 14], [16, 17, 18, 19], (15, 20))
    );
    assert_eq!(
        (
            master.failed_group_messages_per_turn,
            master.worker_stream_buffer
        ),
        (21, 22)
    );
    assert_eq!(
        master_outbox(&config, &BTreeMap::new()).unwrap().per_pass,
        23
    );
    assert_eq!(master.trigger_runs_kept, 54);
    let secs = Duration::from_secs;
    assert_eq!(
        (
            master.for_future_tolerance,
            master.dispatch.code_retry_delay
        ),
        (secs(24), secs(25))
    );
    assert_eq!(
        (master.samples.rollup_grace, master.samples.node_heartbeat),
        (secs(26), secs(27))
    );
    let api = ApiTimings::of(&config);
    let signed = |s: i64| jiff::SignedDuration::from_secs(s);
    assert_eq!(
        api.api.cache,
        schedr_api::series::cache::CacheLimits {
            final_after: signed(28 * 60),
            keys: 29,
            buckets: 30,
        }
    );
    assert_eq!(
        api.api.limits,
        schedr_api::state::ApiLimits {
            memory_peaks_window: signed(31 * 3600),
            memory_peaks_runs: 32,
            event_future_tolerance: signed(33),
            masters_heard_within: signed(3 * 27),
            sampled_within: signed(3 * 49),
        }
    );
    assert_eq!(
        (api.api.events.backlog, api.api.events.changes_rows),
        (34, 36)
    );
    assert_eq!(
        auth_timings(&config.timings, &config.limits).remembered_max,
        35
    );
    assert_eq!(ui_timings(&config.timings, &config.limits).backlog, 37);
    assert_eq!(
        client_timeouts(&config),
        schedr_client::Timeouts {
            connect: secs(38),
            request: secs(39),
            command_wait: secs(40),
            stream_idle: secs(91),
        }
    );
    assert_eq!(api.command_wait, secs(40));
    let w = worker_timeouts(&config);
    assert_eq!(
        (
            [w.results_per_journal_group, w.starts_per_journal_group],
            [w.result_resends, w.result_resend_gap_max],
            [w.unacked_messages_kept, w.unsent_connection_answers],
            [w.task_connections_open, w.watcher_log_backlog],
        ),
        ([41, 42], [43, 44], [45, 46], [47, 48])
    );
    assert_eq!(
        [
            w.extension_reports_per_second,
            w.extension_reports_at_once,
            w.extension_events_pending
        ],
        [50, 51, 52]
    );
    assert_eq!(master.samples.events_kept, 53);
    assert_eq!((w.register, w.unanswered), (secs(92), secs(93)));
}

/// M5.2i9 (DN29, agy's review): extensions' services hold `service_memory` all the time: it
/// comes off what the slots split and off what one task may ask for.
#[test]
fn services_memory_comes_off_the_budget_and_the_ceiling() {
    let mut config = config();
    let limit: u64 = 1 << 30;
    let plain = memory_watch(&config, Some(limit), WORKER_RESERVE);
    let mut plugin: schedr_config::config::ExtensionPlugin =
        serde_json::from_value(serde_json::json!({
            "command": ["/opt/x"], "versions": ["1.0"], "service": ["/opt/x", "--service"]
        }))
        .unwrap();
    plugin.service_memory = 256 << 20;
    config
        .extensions
        .plugins
        .insert("a".to_owned(), plugin.clone());
    config.extensions.plugins.insert("b".to_owned(), plugin);
    assert_eq!(services_memory(&config), 512 << 20);
    let watch = memory_watch(&config, Some(limit), WORKER_RESERVE);
    let room = limit - limit / 100 * 10 - (512 << 20);
    assert_eq!(watch.ceiling, Some(room));
    assert_eq!(watch.budget, Some(room / 2));
    assert_eq!(plain.ceiling, Some(limit - limit / 100 * 10));
}
