# Code map

Where each part of schedr lives, briefly; each topic's "Where in code" has the detail. From NEXT_SESSION.md
(moved here 2026-11-08); check against the tree before relying on a line.

- `crates/schedr-model`: shared types (`logs.rs`: the log endpoint's headers and part sizes; `trigger.rs`, `commands.rs` with every command,
  `runner.rs` with `ErrorSummary` and the error kinds `TASK_NOT_FOUND` / `DAG_FILE_MISSING`,
  `version.rs` with `SchedrVersion`).
- `crates/schedr-db`: sqlx, SQLite and Postgres, with dialect placeholders `{uuid}`, `{ts}`,
  `{json}` and `{text}`; INTEGER columns are read as i32. `workers.rs` (registry, `drained`),
  `dags.rs` (parses, `root_hashes`), `attempts.rs` (its parts in `attempts/` by an attempt's
  life: assign, starts, ends, cleanups, outputs), `instances.rs` (`cancel_requested_at`),
  `reads.rs` (API reads, `run_code_hashes`).
- `crates/schedr-agent`: the worker agent.
  - `agent.rs`: the loop (sessions, offline waits, assignments, `Finished`, drain wiring).
    Its parts in `agent/`: `executor.rs` (`Executor`, `ProcessExecutor`), `session.rs`
    (registering, heartbeats, the master's clock, deadlines), `shutdown.rs` (drain),
    `journaling.rs` (recovery, records, kept cleanups), `stream.rs` (the master's messages),
    `assign.rs` (queue, refusals, starts, results), `triggers.rs`, `code.rs` (hashes, parses,
    connection jobs); the tests in `agent/tests/` by the same areas.
  - `journal.rs`: the on-disk journal and orphan stopping; `drain.rs`: the drain's timing.
  - `logs.rs`: the log endpoint; `retention.rs`: the log sweep.
  - `launch.rs` / `process.rs` / `supervise.rs`: processes; `attempt.rs`: planning;
    `watch.rs` / `scan.rs`: root hashes.
- `crates/schedr-master`:
  - `core.rs`: the master's core, split by area in `core/`: `arrivals.rs`, `registration.rs`,
    `messages.rs`, `round_parts.rs` (the tick and its parts), `code.rs` (`sync_code`), `cleanup.rs`.
  - `discovery.rs`: reported hashes, the current code per root, parse jobs (`parse_jobs.rs`).
  - `dispatch.rs`: the dispatcher, split by area in `dispatch/`: `assign.rs` (assignment, code
    wait, wait reasons, refusals), `results.rs` (starts, finishes, rejections), `loss.rs`,
    `commands.rs` (cancel, retry), `triggers.rs` (placement).
  - `workers.rs`: the live registry, `Needs`, the spread choice.
  - `execution.rs` / `progress.rs`: run state; `commands.rs`: applying commands;
    `service.rs`: the gRPC service (`Hub`), its `service/` `loops.rs`, `round.rs`, `turn.rs` and
    `stream.rs`; scheduling in `scheduler.rs` and friends.
- `go/`: the Go module for other programs: the root (envelopes, keys, items, receipts), `parcels/`, `bus/`,
  `mailbox/`, `postmanconfig/`; its vectors written by `crates/schedr-postman/src/round/tests/vectors.rs`.
- `crates/schedr-api`: the REST `/api/v1` (axum, utoipa → `schema/openapi.json` via
  `cargo xtask`); `routes.rs` and `views.rs`, each by resource in `routes/` and `views/`;
  `logs.rs`: the log proxy (`LogSource`, `HttpLogSource`).
- `crates/schedr-tls`: `material.rs` (PEM → rustls configs, the fixed worker name),
  `reload.rs` (`Tls`, polling the files), `incoming.rs` (the listener doing handshakes, for
  tonic and axum), `connect.rs` (the worker's channel), `testing.rs` (feature `testing`).
- `crates/schedr`: the binary.
  - `roles.rs`: what every role shares (`until`, `served`, `Observed`, `start_ops`), `stop_on_signal`
    (a count of stop requests: the first drains a worker, a second interrupts). Its parts in
    `roles/`: `master.rs`, `webserver.rs` (the API, the mailbox port), `ui.rs`, `worker.rs`
    (`WorkerLinks`, `lock_journal`), `settings.rs` (`agent_settings`, `master_settings`,
    `log_endpoint`, the timings), `access.rs` (`role_tls`, a worker's identity, auth),
    `database.rs` (reaching it, its schema), `lease.rs` (taken, led under, held to migrate); the
    tests in `roles/tests/` by the same areas.
  - `standalone.rs` (drains its worker before stopping master and API), `cli.rs`, `app.rs`,
    `user.rs` (server commands), `local.rs` (`dags check` / `dags test`), `client.rs`,
    `interpreter.rs`, `times.rs`.
- `python/schedr`: the native API, `_serialization`, `runner/` (started with an inherited
  socket in `SCHEDR_AGENT_FD`; modes `parse` and `task`), `testing.py`.
- `examples/`: example DAGs and their tests, `examples/kubernetes/` (Dockerfile, standalone
  StatefulSet); `scripts/smoke-wheel.sh`: the wheel's smoke test.
