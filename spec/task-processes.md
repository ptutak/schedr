# task-processes

## processes

- `task-processes/processes/shim` [built] (D13, D14): The fork server forks a shim per task, which makes the task's process group, reports its PID, exit, core dumps and usage (null when unreadable), and reaps it only after the agent closes the status socket.
- `task-processes/processes/spawned-usage` [built] (D18): For a spawned task the agent reads CPU time and major faults from its zombie; peak RSS and context switches are null.
- `task-processes/processes/forked-exit` [built] (D15): A forked task waits for its non-daemon threads and runs its own exit handlers before exiting, the server's inherited handlers cleared.
- `task-processes/processes/interpreters` [built] (D385): A worker has one set of interpreters for all its DAG roots; another set is another worker with its own queues.

## fork-server

- `task-processes/fork-server/preload-retry` [built] (D19, D20): A fork server whose preload import fails is retried with backoff for `[worker] fork_server_import_retry` (20 minutes; 0 none), then stays disabled until restart; threads after preload or a version mismatch disable it at once; the log and a metric show it.

## supervision

- `task-processes/supervision/timeout` [built] (D116, D213): A task's timeout covers the whole attempt from its launch (secret and connection reads, startup, fork-server waits); the process gets only what remains; exhausted before launch, no process starts and the attempt ends `timed_out`, its connection files removed.
- `task-processes/supervision/group-grace` [built] (D100): When a cancelled task's main process exits, the rest of its group keeps the remaining grace, then is killed.

## extensions

- `task-processes/extensions/task-kind` [built] (D510, DN15): An extension task (`TaskKind::Extension { name, version, payload }`) is an ordinary slotted task on the master, run by a plugin executable the worker starts and supervises as the Python runner (timeout, SIGTERM then SIGKILL, the memory watchdog, the log), always its own process; it speaks the runner protocol over `SCHEDR_AGENT_FD` (a handshake, then `extension_task`; secrets, connections, API calls, handles; `task_succeeded` or `task_failed`), its cleanup run with its handles after any end.
- `task-processes/extensions/found` [built] (D510): A worker knows its plugins from config (a path and the versions each serves) and, with `[extensions] discover = true`, from `schedr-ext-*` on `PATH` (`--describe`), config winning; `Register.extensions` announces them; a worker without one rejects the task without a try.
- `task-processes/extensions/packages` [built] (D510, DN17, DN34): Authors use `schedr_extension` (Python, importing nothing of `schedr`) or the published Rust crate, standing on its own.
- `task-processes/extensions/observed` [built] (D513, D516, D519): A plugin reports a status (phase, message, progress), links (http and https only), its own declared metrics (undeclared dropped) stored as worker samples and on the worker's `/metrics`, and asks `stop_reason_get` for why it was stopped; each extension has its own page of declared panels (chart kinds, rows, 20 colours, `point`, `combine`, `group_by`, `limit`); shell plugins declare these in config; command tasks get `task-ctx status` and `link`.
- `task-processes/extensions/never-hold-master` [built] (D521): An extension's reports never slow the master: they go through a bounded queue and a writer of their own, dropped (counted, warned) under pressure.
- `task-processes/extensions/service` [built] (D518): An extension may have a service: one long-running process per worker (`[extensions.<name>] service`), ready within `service_ready_timeout` (60 s), each attempt given a private connection to it; restarted on a crash or past `service_memory` (256 MiB) with backoff, turned off past `service_restarts` (5) within `service_settle` (24 h).
- `task-processes/extensions/service-calls` [built] (D536): Python tasks, sensors and triggers call a service's methods it offers to tasks through the agent (one call at a time per caller); the agent lets a caller reach only the services it uses, at its version, while ready.
- `task-processes/extensions/typed-interfaces` [built] (D537, D538): An extension's interface declares its service (`connect_service(Protocol, name=, versions=)`, implemented by `serve_service`, checked at its start) and its plugin (`connect_plugin(Protocol, ...)`, a typed task factory whose arguments are constants or upstream outputs, its output routed as a task's).
- `task-processes/extensions/any-language` [built] (D539): A service in any language is called through the same proxy; the JSON form of a task's types is public, with a schema and a fingerprint per method.
