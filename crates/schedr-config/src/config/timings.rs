//! The hidden timings and limits (`SCHEDR_HIDDEN__*`).

use super::Duration;

/// The timings that aren't a user's to choose, each tuned, tied to others, or what the cluster's
/// correctness depends on (a wrong value can run tasks twice, or lose a healthy worker): fixed,
/// not configuration. Only `SCHEDR_HIDDEN__*` changes them, which is what the tests do, to run
/// in seconds; anyone else does so at their own risk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Timings {
    /// How often the master's loop runs (scheduler, commands, dispatching).
    pub tick_interval: Duration,
    /// How often workers send `Heartbeat` (the master's setting, sent to every worker).
    pub heartbeat_interval: Duration,
    /// A worker silent for this long is lost.
    pub lease_timeout: Duration,
    /// How long no alive worker must report a script root before DAG roots using it are no
    /// longer withdrawn for it (decision 303).
    pub script_root_grace: Duration,
    /// How far before the newest event an `EventNamed` trigger acted on it looks again, for one
    /// stored late (decision 354: a post's time is taken before it commits, and webservers'
    /// clocks differ); the keys its DAG has are skipped. Longer than a `query_timeout` and the
    /// webservers' clock skew.
    pub event_lookback: Duration,
    /// How long the master's lease lasts (one master per database: a second one waits as a
    /// standby, and takes over at most this long after the first dies); renewed every third
    /// of it. At least three `query_timeout`s, shorter than `loop_stall_timeout`.
    pub lease_period: Duration,
    /// After a commit cut off by the time limit or a lost connection, how long the master reads
    /// back whether it was stored (holding its lock: rounds and worker messages wait). Not seen
    /// by then: taken as not stored.
    pub read_back_window: Duration,
    /// How often it reads back within `read_back_window`.
    pub read_back_interval: Duration,
    /// The longest a query (or waiting for a connection) may take; a write's transaction, a
    /// few of these. Shorter than `loop_stall_timeout`, so one hung query doesn't look
    /// like a stuck loop, and at most a third of `lease_period`.
    pub query_timeout: Duration,
    /// The master's liveness fails when its scheduling loop hasn't started an iteration for
    /// this long.
    pub loop_stall_timeout: Duration,
    /// How long a task whose assignment fails on its own (its data won't read, the database
    /// refuses it) is left out of the rounds, so the others go on, before it is tried again.
    pub set_aside: Duration,
    /// The least an `@sensor(wait_for=...)`'s call gets once it is handed its run, though its
    /// `max_wait` is nearly or already out: the run ended within it (decision 353).
    pub handed_call_min: Duration,
    /// How long a lost worker's cleanup waits, on top of the cancel grace, before it moves: a
    /// worker only cut off has stopped the task by then (decision 256).
    pub cleanup_move_wait: Duration,
    /// How often the master's writer of extensions' reports writes what was queued (decision
    /// 521): their writes at most this often.
    pub extension_flush_interval: Duration,
    /// The longest one write of extensions' reports may take; past it, they are dropped
    /// (decision 521), so a slow database never holds them up for long.
    pub extension_write_timeout: Duration,
    /// How often the master writes its workers' last heartbeats and watcher hosts at most, off
    /// its core's lock (decision note 64). (`MASTER__REGISTRY_FLUSH_INTERVAL`)
    pub registry_flush_interval: Duration,
    /// How often the master writes the timeline's lines held (M5.3k), sooner when half its room
    /// is used. (`MASTER__TIMELINE_FLUSH_INTERVAL`)
    pub timeline_flush_interval: Duration,
    /// How long a message the outbox gave a postman waits before it is given out again, after
    /// its first try (decision note 67); doubling each try. (`WEBSERVER__MAILBOX_RETRY_FIRST`)
    pub mailbox_retry_first: Duration,
    /// The longest a message given out waits before it is given out again.
    /// (`WEBSERVER__MAILBOX_RETRY_MOST`)
    pub mailbox_retry_most: Duration,
    /// How long a Parcel sent waits for its receipt before it is repeated (the whole Parcel
    /// before `delivered`, a probe after), after its first send (decision 549); doubling each
    /// repeat. (`WEBSERVER__PARCEL_REPEAT_FIRST`)
    pub parcel_repeat_first: Duration,
    /// The longest a Parcel sent waits between two repeats. (`WEBSERVER__PARCEL_REPEAT_MOST`)
    pub parcel_repeat_most: Duration,
    /// How long past its sender's deadline a Parcel received is remembered, for the clocks'
    /// skew between deployments (decision note 101). (`WEBSERVER__PARCEL_SKEW`)
    pub parcel_skew: Duration,
    /// How long a postman's lease on this deployment's outbox lasts unless its copy fetches
    /// again (decision note 80). (`WEBSERVER__POSTMAN_LEASE`)
    pub postman_lease: Duration,
    /// How long `schedr-postman` waits after a round that moved nothing, at most, before the next
    /// (one that delivered, acked or committed something is followed at once). (`POSTMAN__ROUND`)
    pub postman_round: Duration,
    /// How often an idle `schedr-postman` looks at what its buses received meanwhile (in memory),
    /// starting a round as soon as anything is there. (`POSTMAN__PEEK`)
    pub postman_peek: Duration,
    /// How long `schedr-postman` remembers an envelope ID it handed a deployment (decision note
    /// 63). (`POSTMAN__SEEN_FOR`)
    pub postman_seen_for: Duration,
    /// How long a deployment that refused deliveries in a row is left out at first, doubling
    /// each time (decision note 70). (`POSTMAN__OUT_FIRST`)
    pub postman_out_first: Duration,
    /// The longest a deployment is left out. (`POSTMAN__OUT_MOST`)
    pub postman_out_most: Duration,
    /// The longest a bus may take to say it accepted what was published, or to connect.
    /// (`POSTMAN__BUS_TIMEOUT`)
    pub postman_bus_timeout: Duration,
    /// How long a Kafka bus may read nothing before it makes new clients, doubled after each
    /// renewal that read nothing since, to an hour (B337: librdkafka ignores a topic recreated
    /// with a lower leader epoch for as long as the client lives; decision note 122); also the
    /// least between two renewals after every broker was away. (`POSTMAN__KAFKA_STALL`)
    pub postman_kafka_stall: Duration,
    /// The longest between two reports a `schedr-postman` copy sends a deployment (decision
    /// note 95). (`POSTMAN__REPORT_EVERY`)
    pub postman_report_every: Duration,
    /// The longest one write of timeline lines may take; past it, they are dropped, counted.
    /// (`MASTER__TIMELINE_WRITE_TIMEOUT`)
    pub timeline_write_timeout: Duration,
    /// How often the runs and DAGs written to since are pruned to their newest lines.
    /// (`MASTER__TIMELINE_PRUNE_INTERVAL`)
    pub timeline_prune_interval: Duration,
    /// How often a master whose listening for commands failed to start (the database too slow
    /// to check for a pooler, or unreachable) tries again; it polls meanwhile.
    pub listen_retry: Duration,
    /// How often the web UI's live pages are told to read themselves again when the
    /// database's changes can't be followed (`[database] change_notifications = false`, or no
    /// listening connection).
    pub refresh_interval: Duration,
    /// How long connecting to a worker may take, to fetch a task's log. Raise it on a slow
    /// network between the webserver and the workers.
    pub worker_connect_timeout: Duration,
    /// From a drain's SIGKILL of the tasks still running to the end of
    /// `termination_grace_period`: time to report them interrupted and deregister before the
    /// pod is killed (with `0s`, their results may not reach the master, and they end `lost`).
    pub drain_report_period: Duration,
    /// How often the watchdog samples each task's memory.
    pub memory_check_interval: Duration,
    /// How long a peer has to complete the TLS handshake. Raise it for slow clients; lower it to
    /// drop stalled connections sooner.
    pub handshake_timeout: Duration,
    /// How long a stopped or ended task's output may take to reach its log (a process it started
    /// can hold the pipes open); then what is left of the task's process group is killed (B274).
    pub output_drain_timeout: Duration,
    /// How long a fork server may take to answer a request; then it is restarted, and the task
    /// spawned.
    pub fork_answer_timeout: Duration,
    /// The first wait before a fork server is restarted; it doubles up to `fork_backoff_max`.
    pub fork_backoff_first: Duration,
    /// The longest wait before a fork server is restarted.
    pub fork_backoff_max: Duration,
    /// A fork server up for this long starts its restarts' waits over.
    pub fork_backoff_reset_after: Duration,
    /// The first wait before a crashed extension's service (decision 518) is started again; it
    /// doubles up to `service_backoff_max`.
    pub service_backoff_first: Duration,
    /// The longest wait before a crashed service is started again.
    pub service_backoff_max: Duration,
    /// How often old task logs are swept.
    pub log_sweep_interval: Duration,
    /// How often an orphan found at start is looked at while it stops.
    pub orphan_poll: Duration,
    /// How long an orphan may take to go after SIGKILL.
    pub orphan_kill_wait: Duration,
    /// How long an orphan found at start gets from SIGTERM to SIGKILL.
    pub orphan_grace: Duration,
    /// The first wait after the master connection drops; it doubles up to
    /// `reconnect_backoff_max`, with jitter.
    pub reconnect_backoff_first: Duration,
    /// The longest wait between tries to reach the master.
    pub reconnect_backoff_max: Duration,
    /// How often the agent's loop turns at least, however quiet. Shorter than
    /// `loop_stall_timeout`, or a quiet agent looks stuck.
    pub worker_alive_interval: Duration,
    /// How long a stopping worker waits for the master to take its deregistering, at most
    /// (the drain's end bounds it; by default that end alone, B242).
    pub deregister_wait: Duration,
    /// How often a drain looks at what is left.
    pub drain_tick: Duration,
    /// How often a worker compares its waiting queue's head with the cluster's slow-equals,
    /// giving back one task each time it is older (decision 509).
    pub queue_check_interval: Duration,
    /// How often a worker sends its plugins' metric figures to the master (decision 513).
    pub extension_figures_interval: Duration,
    /// How long a drained worker waits for the master to acknowledge its last results; never
    /// past half the report period before the grace period ends, left to deregister and exit.
    pub drain_ack_wait: Duration,
    /// How often a stopped task's process group is looked at until it is gone.
    pub stop_poll: Duration,
    /// How long a connection test's process gets from SIGTERM to SIGKILL.
    pub connection_job_cancel_grace: Duration,
    /// A Vault token's renewal never comes sooner than this.
    pub vault_min_renew_wait: Duration,
    /// How far back a worker looks for its tightest master-time sample (decision 447).
    pub master_sample_window: Duration,
    /// How far apart the master's wall clock and a worker's may be, beyond the round trip, before
    /// the worker warns (decision 449, B232).
    pub clock_skew_warning: Duration,
    /// How often a Vault session with nothing to renew is looked at again.
    pub vault_renew_check: Duration,
    /// How soon a failed Vault renewal is tried again, while the token lasts.
    pub vault_renew_retry: Duration,
    /// The least time between the trigger loop's passes.
    pub round_gap: Duration,
    /// The least time between the end of a round and the next one finished tasks wake: its
    /// slow parts (commands, expiry, the rest) run once a tick interval at most,
    /// so these rounds are short (M5.2cB4).
    pub task_round_gap: Duration,
    /// After notifications failed, how long until they are tried again; polling goes on
    /// meanwhile.
    pub notification_retry: Duration,
    /// How often the master's loop turns at least while it waits. Shorter than
    /// `loop_stall_timeout`, or a waiting master looks stuck.
    pub master_alive_interval: Duration,
    /// How often the master's gauges are read from the database.
    pub gauge_refresh: Duration,
    /// How often the master's sender looks for notifications to deliver.
    pub outbox_poll: Duration,
    /// A master's tick at least this long is logged with its parts' times and its waits for the
    /// core's lock ("a slow tick", M5.3e); zero, none are.
    pub slow_tick_log: Duration,
    /// The first wait before a notification that failed is tried again; it doubles up to
    /// `outbox_retry_max`.
    pub outbox_retry_first: Duration,
    /// The longest wait before a notification that failed is tried again.
    pub outbox_retry_max: Duration,
    /// How often the master's retention job deletes what `[retention]` no longer keeps
    /// (decision 432).
    pub retention_interval: Duration,
    /// How often the leading master samples each process, and a webserver itself (decision
    /// 464).
    pub sample_interval: Duration,
    /// How long the minute samples are kept.
    pub samples_kept: Duration,
    /// How long the 15-minute rollups are kept.
    pub rollups_kept: Duration,
    /// The first wait before a failed parse job is tried again; it doubles up to
    /// `parse_retry_max`.
    pub parse_retry_first: Duration,
    /// The longest wait before a failed parse job is tried again.
    pub parse_retry_max: Duration,
    /// How often a master writes its row of the deployment's nodes.
    pub node_heartbeat: Duration,
    /// How often changes are read where they aren't announced (`SQLite`).
    pub changes_poll_interval: Duration,
    /// How often the webserver looks at whether the database announces its changes.
    pub events_recheck: Duration,
    /// How often an event stream gets a comment, keeping idle connections open through proxies.
    pub events_keep_alive: Duration,
    /// How soon following the database's changes is tried again after a failure.
    pub events_retry: Duration,
    /// How often the users and token files are looked at for a change. A removed user or a
    /// changed password keeps working this long: raising it delays revocation.
    pub auth_recheck: Duration,
    /// How long a password check that passed is remembered, instead of running bcrypt again. A
    /// change of the users file forgets them all.
    pub auth_remembered: Duration,
    /// How long running requests get once the server stops; then they are cut.
    pub requests_grace: Duration,
    /// How often a webserver started before the migration looks again.
    pub schema_retry: Duration,
    /// How often a page's stream gets a `ping`, and the log tail a comment.
    pub ui_keep_alive: Duration,
    /// A page's stream sends at most one `change` this often, per deployment.
    pub ui_coalesce: Duration,
    /// How often the log tail reads the log.
    pub ui_tail_interval: Duration,
    /// How long the log tail keeps trying a log out of reach before it says so and stops.
    pub ui_tail_give_up: Duration,
    /// A Runs page read that took longer than this is slow (its deployments' answers).
    pub ui_slow_read: Duration,
    /// After a slow read, the page reads again on a change at most this often.
    pub ui_slow_read_wait: Duration,
    /// The first wait before a relay opens its stream again; it doubles up to `relay_retry_max`.
    pub ui_relay_retry_first: Duration,
    /// The longest wait between a relay's tries.
    pub ui_relay_retry_max: Duration,
    /// A postman's report older than this is shown stale on the Deployments page and its
    /// counts not summed (decision note 94).
    pub ui_postman_stale: Duration,
    /// Once a standalone's master failed, how long its worker gets to stop.
    pub worker_stop_after_failure: Duration,
    /// How long a listener waits after a failed accept (too many open files), instead of
    /// spinning.
    pub accept_retry: Duration,
    /// The wait before a failed trigger starts again; it doubles with each failure in a row.
    pub trigger_restart_backoff: Duration,
    /// The most it waits.
    pub trigger_restart_backoff_max: Duration,
    /// How long after its end a Metrics bucket is final, kept by the webserver between requests
    /// (decision 492): longer than the rollup's grace, with room for the writers' clocks. (`WEBSERVER__METRICS_FINAL_AFTER`)
    pub metrics_final_after: Duration,
    /// How long after its end a samples window waits to be rolled up, so a sample stored late is
    /// in it; shorter than `metrics_final_after`. (`MASTER__SAMPLE_ROLLUP_GRACE`)
    pub sample_rollup_grace: Duration,
    /// How far back the DAG page's memory p95s reach (decision 467). (`WEBSERVER__MEMORY_PEAKS_WINDOW`)
    pub memory_peaks_window: Duration,
    /// How far ahead of the clock a posted event's `at` may be, posted to a webserver or by a
    /// task through its master (`EVENTS__FUTURE_TOLERANCE`).
    pub event_future_tolerance: Duration,
    /// How far ahead of the master's clock a run's `--for` may be. (`MASTER__FOR_FUTURE_TOLERANCE`)
    pub for_future_tolerance: Duration,
    /// The least the cluster's slow-equals is (decision 509). (`MASTER__SLOW_EQUALS_FLOOR`)
    pub slow_equals_floor: Duration,
    /// When a task whose code wasn't on its worker yet is tried again: about a git-sync interval
    /// and the settle time. (`MASTER__CODE_RETRY_DELAY`)
    pub code_retry_delay: Duration,
    /// How long a master's row stays after its last heartbeat before it is removed. (`MASTER__NODE_ROW_KEPT`)
    pub node_row_kept: Duration,
    /// How long the CLI and `schedr ui` wait to connect to a webserver. (`CLIENT__CONNECT_TIMEOUT`)
    pub client_connect_timeout: Duration,
    /// How long an extension task no worker of its queue offers waits before it is
    /// `unschedulable` (decision 529). (`MASTER__UNOFFERED_WAIT`)
    pub unoffered_wait: Duration,
    /// How long a worker waits for a stream to open and the master to register it. (`WORKER__REGISTER_TIMEOUT`)
    pub register_timeout: Duration,
    /// How long a worker's registered stream may go unanswered before it opens another, at most
    /// half the lease. (`WORKER__UNANSWERED_TIMEOUT`)
    pub unanswered_timeout: Duration,
    /// How long `schedr ui` waits for the next bytes of a webserver's live stream. (`CLIENT__STREAM_IDLE`)
    pub client_stream_idle: Duration,
    /// How long a worker waits for the master's address to answer before it tries again. (`WORKER__MASTER_CONNECT_TIMEOUT`)
    pub master_connect_timeout: Duration,
    /// How long one request of the CLI or `schedr ui` to a webserver may take. (`CLIENT__REQUEST_TIMEOUT`)
    pub client_request_timeout: Duration,
    /// How long the CLI and `schedr ui` wait for the master's decision on a command. (`CLIENT__COMMAND_WAIT`)
    pub client_command_wait: Duration,
    /// How long `schedr dags test` waits for its run. (`DAGS__TEST_RUN_TIMEOUT`)
    pub dags_test_run_timeout: Duration,
    /// The `SCHEDR_HIDDEN__*` variables set, each warned about when starting.
    pub overridden: Vec<String>,
}

impl Default for Timings {
    /// The values every deployment runs with.
    #[allow(clippy::too_many_lines)] // a line a timing
    fn default() -> Self {
        Self {
            tick_interval: Duration::from_secs(1),
            heartbeat_interval: Duration::from_secs(10),
            lease_timeout: Duration::from_secs(60),
            script_root_grace: Duration::from_mins(5),
            event_lookback: Duration::from_mins(1),
            lease_period: Duration::from_secs(30),
            read_back_window: Duration::from_secs(3),
            read_back_interval: Duration::from_millis(500),
            query_timeout: Duration::from_secs(10),
            loop_stall_timeout: Duration::from_secs(120),
            set_aside: Duration::from_mins(1),
            handed_call_min: Duration::from_mins(1),
            cleanup_move_wait: Duration::from_secs(10),
            extension_flush_interval: Duration::from_secs(1),
            extension_write_timeout: Duration::from_secs(2),
            registry_flush_interval: Duration::from_secs(1),
            timeline_flush_interval: Duration::from_secs(1),
            mailbox_retry_first: Duration::from_secs(10),
            mailbox_retry_most: Duration::from_mins(5),
            parcel_repeat_first: Duration::from_secs(10),
            parcel_repeat_most: Duration::from_mins(5),
            parcel_skew: Duration::from_hours(1),
            postman_lease: Duration::from_secs(30),
            postman_round: Duration::from_secs(1),
            postman_peek: Duration::from_millis(50),
            postman_seen_for: Duration::from_mins(10),
            postman_out_first: Duration::from_secs(10),
            postman_out_most: Duration::from_mins(10),
            postman_bus_timeout: Duration::from_secs(30),
            postman_kafka_stall: Duration::from_mins(10),
            postman_report_every: Duration::from_secs(30),
            timeline_write_timeout: Duration::from_secs(2),
            timeline_prune_interval: Duration::from_mins(1),
            listen_retry: Duration::from_mins(30),
            refresh_interval: Duration::from_secs(15),
            worker_connect_timeout: Duration::from_secs(5),
            drain_report_period: Duration::from_secs(2),
            memory_check_interval: Duration::from_secs(1),
            handshake_timeout: Duration::from_secs(10),
            output_drain_timeout: Duration::from_secs(5),
            fork_answer_timeout: Duration::from_secs(30),
            fork_backoff_first: Duration::from_secs(1),
            fork_backoff_max: Duration::from_mins(5),
            fork_backoff_reset_after: Duration::from_mins(10),
            service_backoff_first: Duration::from_secs(1),
            service_backoff_max: Duration::from_mins(1),
            log_sweep_interval: Duration::from_hours(1),
            orphan_poll: Duration::from_millis(50),
            orphan_kill_wait: Duration::from_secs(5),
            orphan_grace: Duration::from_secs(10),
            reconnect_backoff_first: Duration::from_millis(200),
            reconnect_backoff_max: Duration::from_secs(30),
            worker_alive_interval: Duration::from_secs(5),
            deregister_wait: Duration::from_hours(1),
            drain_tick: Duration::from_millis(100),
            queue_check_interval: Duration::from_secs(1),
            extension_figures_interval: Duration::from_mins(1),
            drain_ack_wait: Duration::from_secs(5),
            stop_poll: Duration::from_millis(100),
            connection_job_cancel_grace: Duration::from_secs(5),
            vault_min_renew_wait: Duration::from_secs(1),
            master_sample_window: Duration::from_mins(10),
            clock_skew_warning: Duration::from_secs(2),
            vault_renew_check: Duration::from_mins(1),
            vault_renew_retry: Duration::from_secs(10),
            round_gap: Duration::from_millis(50),
            task_round_gap: Duration::from_millis(10),
            notification_retry: Duration::from_secs(30),
            master_alive_interval: Duration::from_secs(5),
            gauge_refresh: Duration::from_secs(15),
            outbox_poll: Duration::from_secs(5),
            slow_tick_log: Duration::ZERO,
            outbox_retry_first: Duration::from_secs(10),
            outbox_retry_max: Duration::from_secs(3600),
            retention_interval: Duration::from_hours(1),
            sample_interval: Duration::from_mins(1),
            samples_kept: Duration::from_hours(24),
            rollups_kept: Duration::from_hours(24 * 30),
            parse_retry_first: Duration::from_secs(30),
            parse_retry_max: Duration::from_mins(10),
            node_heartbeat: Duration::from_secs(10),
            changes_poll_interval: Duration::from_secs(1),
            events_recheck: Duration::from_mins(1),
            events_keep_alive: Duration::from_secs(15),
            events_retry: Duration::from_secs(1),
            auth_recheck: Duration::from_secs(5),
            auth_remembered: Duration::from_mins(5),
            requests_grace: Duration::from_secs(3),
            schema_retry: Duration::from_secs(5),
            ui_keep_alive: Duration::from_secs(15),
            ui_coalesce: Duration::from_secs(1),
            ui_tail_interval: Duration::from_secs(1),
            ui_tail_give_up: Duration::from_secs(30),
            ui_slow_read: Duration::from_millis(50),
            ui_slow_read_wait: Duration::from_secs(5),
            ui_relay_retry_first: Duration::from_secs(1),
            ui_relay_retry_max: Duration::from_secs(30),
            ui_postman_stale: Duration::from_secs(120),
            worker_stop_after_failure: Duration::from_secs(10),
            accept_retry: Duration::from_millis(100),
            trigger_restart_backoff: Duration::from_secs(5),
            trigger_restart_backoff_max: Duration::from_mins(5),
            metrics_final_after: Duration::from_mins(15),
            sample_rollup_grace: Duration::from_mins(2),
            memory_peaks_window: Duration::from_hours(30 * 24),
            event_future_tolerance: Duration::from_mins(1),
            for_future_tolerance: Duration::from_mins(1),
            slow_equals_floor: Duration::from_secs(1),
            code_retry_delay: Duration::from_secs(35),
            node_row_kept: Duration::from_hours(1),
            client_connect_timeout: Duration::from_secs(5),
            unoffered_wait: Duration::from_mins(10),
            register_timeout: Duration::from_secs(10),
            unanswered_timeout: Duration::from_secs(25),
            client_stream_idle: Duration::from_mins(1),
            master_connect_timeout: Duration::from_secs(5),
            client_request_timeout: Duration::from_secs(30),
            client_command_wait: Duration::from_secs(30),
            dags_test_run_timeout: Duration::from_hours(1),
            overridden: Vec::new(),
        }
    }
}

/// Fixed limits, like [`Timings`] not configuration: only `SCHEDR_HIDDEN__*` changes them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HiddenLimits {
    /// The most records of one kind (wait step hosts, warnings) the master keeps of what a
    /// worker reports (`MASTER__WORKER_REPORT_RECORDS`, B183): an honest agent sends a few.
    pub worker_report_records: usize,
    /// The most characters of each text in them the master keeps
    /// (`MASTER__WORKER_REPORT_TEXT`).
    pub worker_report_text: usize,
    /// The most bytes a notification's body may take once filled
    /// (`MASTER__NOTIFICATION_BODY`): a template using big values many times is refused.
    pub notification_body: usize,
    /// The most runs the retention job deletes in one transaction (`MASTER__RETENTION_BATCH`,
    /// decision 432): one run can hold thousands of rows, and a transaction holds its locks.
    pub retention_batch: usize,
    /// The most messages of one worker the master handles in one turn of its lock
    /// (`MASTER__MESSAGES_PER_TURN`, M4B.3): its `Started`s and `Finished`s stored together.
    pub messages_per_turn: usize,
    /// The Metrics cache's keys at most (each range, all processes or one; decision 492). (`WEBSERVER__METRICS_CACHE_KEYS`)
    pub metrics_cache_keys: usize,
    /// The buckets the Metrics cache keeps for one key at most; past them it reads each time. (`WEBSERVER__METRICS_CACHE_BUCKETS`)
    pub metrics_cache_buckets: usize,
    /// The runs, and one task's attempts, a memory p95 is taken from at most (decision 467). (`WEBSERVER__MEMORY_PEAKS_RUNS`)
    pub memory_peaks_runs: usize,
    /// The most assignments a round makes. (`MASTER__ASSIGNMENTS_PER_ROUND`)
    pub assignments_per_round: usize,
    /// The most assignments a round takes back as never started. (`MASTER__EXPIRIES_PER_ROUND`)
    pub expiries_per_round: usize,
    /// The most waiting reasons a round writes (a statement each). (`MASTER__WAITING_REASONS_PER_ROUND`)
    pub waiting_reasons_per_round: usize,
    /// The most pending reasons a round writes for the tasks past its cap (decision 481). (`MASTER__PENDING_REASONS_PER_ROUND`)
    pub pending_reasons_per_round: usize,
    /// The most commands a round applies. (`MASTER__COMMANDS_PER_ROUND`)
    pub commands_per_round: usize,
    /// The most scheduled runs a round creates for one DAG. (`MASTER__SCHEDULED_RUNS_PER_ROUND`)
    pub scheduled_runs_per_round: usize,
    /// The most task instances a round creates for runs that just started. (`MASTER__STARTED_INSTANCES_PER_ROUND`)
    pub started_instances_per_round: usize,
    /// The most failed tasks a round queues again. (`MASTER__RETRIES_PER_ROUND`)
    pub retries_per_round: usize,
    /// The most runs the scheduler creates for one DAG in one pass. (`MASTER__RUNS_PER_PLANNING_PASS`)
    pub runs_per_planning_pass: usize,
    /// The most runs one pass starts for a DAG started by `RunOf`. (`MASTER__RUN_OF_RUNS_PER_PASS`)
    pub run_of_runs_per_pass: usize,
    /// The most messages of a failed batch of workers' results handled one by one in a round (M4B.3; in the round since M5.2cB). (`MASTER__FAILED_GROUP_MESSAGES_PER_TURN`)
    pub failed_group_messages_per_turn: usize,
    /// The messages that wait for a worker before it is taken for one that stopped reading. (`MASTER__WORKER_STREAM_BUFFER`)
    pub worker_stream_buffer: usize,
    /// The most notifications one pass of the sender delivers. (`MASTER__NOTIFICATIONS_PER_PASS`)
    pub notifications_per_pass: usize,
    /// The factor over the median of the workers' queue head ages that makes the cluster's
    /// slow-equals (decision 509). (`MASTER__SLOW_EQUALS_FACTOR`)
    pub slow_equals_factor: usize,
    /// The most results a worker keeps in its journal as one group (M4B.5). (`WORKER__RESULTS_PER_JOURNAL_GROUP`)
    pub results_per_journal_group: usize,
    /// The most assignments whose journal records a worker writes as one group (M5.1b). (`WORKER__STARTS_PER_JOURNAL_GROUP`)
    pub starts_per_journal_group: usize,
    /// A worker's waiting queue's depth per slot, in hundredths: depth = ceil(slots x this /
    /// 100) (decision 509), 0 to 400, 0 no queue; set as a fraction, e.g. `0.5`. (`WORKER__QUEUE_FACTOR`)
    pub queue_factor_hundredths: u32,
    /// How many times a worker sends a result again over one session before it reconnects. (`WORKER__RESULT_RESENDS`)
    pub result_resends: usize,
    /// The most heartbeats between two sends of an unacknowledged result (B41). (`WORKER__RESULT_RESEND_GAP_MAX`)
    pub result_resend_gap_max: usize,
    /// The messages a worker keeps waiting to be heard of (B240), the oldest dropped first. (`WORKER__UNACKED_MESSAGES_KEPT`)
    pub unacked_messages_kept: usize,
    /// The connections jobs' answers a worker keeps while no master listens. (`WORKER__UNSENT_CONNECTION_ANSWERS`)
    pub unsent_connection_answers: usize,
    /// The most connections a task may have open to its agent at once. (`WORKER__TASK_CONNECTIONS_OPEN`)
    pub task_connections_open: usize,
    /// The messages of a wait step waiting for its attempt before its host waits too. (`WORKER__WATCHER_LOG_BACKLOG`)
    pub watcher_log_backlog: usize,
    /// The reports an extension attempt sends a second (decision 513): past them, its newest
    /// status waits for its end and a link is dropped. (`WORKER__EXTENSION_REPORTS_PER_SECOND`)
    pub extension_reports_per_second: usize,
    /// The reports it sends at once after a quiet spell. (`WORKER__EXTENSION_REPORTS_AT_ONCE`)
    pub extension_reports_at_once: usize,
    /// The extension events (DN19) a worker holds for its next heartbeat: past them, the oldest
    /// go. (`WORKER__EXTENSION_EVENTS_PENDING`)
    pub extension_events_pending: usize,
    /// The events the master keeps per extension, the newest. (`MASTER__EXTENSION_EVENTS_KEPT`)
    pub extension_events_kept: usize,
    /// The runs of a DAG's trigger the master keeps, the newest, for their logs (B272).
    /// (`MASTER__TRIGGER_RUNS_KEPT`)
    pub trigger_runs_kept: usize,
    /// The extensions' reports the master holds for its writer (decision 521): past them, a
    /// report is dropped, never waited for. (`MASTER__EXTENSION_QUEUE`)
    pub extension_queue: usize,
    /// The events of one extension the master's writer keeps of a flush, the rest dropped
    /// (decision 521). (`MASTER__EXTENSION_EVENTS_PER_FLUSH`)
    pub extension_events_per_flush: usize,
    /// The timeline lines the master holds for its writer (M5.3k): past them, the oldest go,
    /// counted, never the round waiting. (`MASTER__TIMELINE_QUEUE`)
    pub timeline_queue: usize,
    /// The timeline lines kept per run and per DAG, the newest. (`MASTER__TIMELINE_KEPT`)
    pub timeline_kept: usize,
    /// The most messages the outbox gives a postman at once, and a delivery to the inbox takes
    /// (decision note 58). (`WEBSERVER__MAILBOX_BATCH`)
    pub mailbox_batch: usize,
    /// The most bytes one delivery to the inbox may carry; the outbox tells the postman, which
    /// splits its deliveries to fit. (`WEBSERVER__MAILBOX_BODY`)
    pub mailbox_body: usize,
    /// How many envelope IDs `schedr-postman` remembers handing each deployment, dropping a
    /// repeat before calling its inbox (decision note 63). (`POSTMAN__SEEN_IDS`)
    pub postman_seen_ids: usize,
    /// The most messages read from one bus that wait for deployments to take them (decision
    /// note 88): past it the bus isn't read until some are taken. (`POSTMAN__BUS_PENDING`)
    pub postman_bus_pending: usize,
    /// The most messages read from one bus in a round. (`POSTMAN__BUS_READ`)
    pub postman_bus_read: usize,
    /// The most message names a postman counts apart in its report's hour; the rest are
    /// summed as one (agy's review of M5.4f). (`POSTMAN__REPORT_NAMES`)
    pub postman_report_names: usize,
    /// The changes a slow event stream may fall behind by before it gets `refresh`. (`WEBSERVER__EVENTS_BACKLOG`)
    pub webserver_events_backlog: usize,
    /// The changes a slow browser may fall behind by before it gets `refresh`. (`UI__EVENTS_BACKLOG`)
    pub ui_events_backlog: usize,
    /// The password checks remembered at once, the oldest dropped first. (`WEBSERVER__AUTH_REMEMBERED_MAX`)
    pub auth_remembered_max: usize,
    /// The most rows of SQLite's `changes` one read takes. (`DATABASE__CHANGES_POLL_ROWS`)
    pub changes_poll_rows: usize,
    /// The DAG versions a process keeps parsed before clearing them. (`DATABASE__DAG_VERSIONS_CACHED`)
    pub dag_versions_cached: usize,
    /// How many TLS handshakes may run at once; beyond them accepting waits. (`TLS__HANDSHAKES_AT_ONCE`)
    pub tls_handshakes_at_once: usize,
    /// The `SCHEDR_HIDDEN__*` variables that changed one.
    pub overridden: Vec<String>,
}

impl Default for HiddenLimits {
    /// 256 records of each kind, 4096 characters of each text, 1 MiB a notification, 100 runs
    /// a retention transaction, 80 messages a turn (decision 484); the rest as each says.
    fn default() -> Self {
        Self {
            worker_report_records: 256,
            worker_report_text: 4096,
            notification_body: 1 << 20,
            retention_batch: 100,
            messages_per_turn: 80,
            metrics_cache_keys: 64,
            metrics_cache_buckets: 100_000,
            memory_peaks_runs: 1000,
            assignments_per_round: 50,
            expiries_per_round: 50,
            waiting_reasons_per_round: 100,
            pending_reasons_per_round: 500,
            commands_per_round: 50,
            scheduled_runs_per_round: 10,
            started_instances_per_round: 2000,
            retries_per_round: 100,
            runs_per_planning_pass: 100,
            run_of_runs_per_pass: 50,
            failed_group_messages_per_turn: 10,
            worker_stream_buffer: 1024,
            notifications_per_pass: 50,
            slow_equals_factor: 3,
            results_per_journal_group: 32,
            starts_per_journal_group: 32,
            queue_factor_hundredths: 50,
            result_resends: 8,
            result_resend_gap_max: 32,
            unacked_messages_kept: 100_000,
            unsent_connection_answers: 16,
            task_connections_open: 64,
            watcher_log_backlog: 16,
            extension_reports_per_second: 10,
            extension_reports_at_once: 50,
            extension_events_pending: 100,
            extension_events_kept: 200,
            trigger_runs_kept: 20,
            extension_queue: 10_000,
            extension_events_per_flush: 100,
            timeline_queue: 10_000,
            timeline_kept: 500,
            mailbox_batch: 500,
            postman_seen_ids: 100_000,
            postman_bus_pending: 10_000,
            postman_bus_read: 1_000,
            postman_report_names: 1_000,
            mailbox_body: 64 * 1024 * 1024,
            webserver_events_backlog: 1024,
            ui_events_backlog: 1024,
            auth_remembered_max: 1000,
            changes_poll_rows: 1000,
            dag_versions_cached: 4096,
            tls_handshakes_at_once: 256,
            overridden: Vec::new(),
        }
    }
}
