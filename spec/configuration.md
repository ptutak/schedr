# configuration

## values

- `configuration/values/public-or-hidden` [built] (D231, D237, D493): A value whose right setting depends on the deployment is a public key with a doc comment; any other tunable is a hidden `SCHEDR_HIDDEN__<SECTION>__<NAME>` setting, its default unchanged; a constant stays in the binary only for a listed reason (data format, protocol, a database's limit, the system, a contract, display, a task's process before configuration).
- `configuration/values/hidden-bounds` [built] (D233, D234, D493, DN71): Each hidden setting is warned about at start; an unknown name or invalid value stops startup (the retired quiet-DAG timings accepted and ignored); a timing is nonzero and at most 3650 days, a limit 1 to 16,777,216, a size in bytes up to 1 GiB.
- `configuration/values/zero-refused` [built] (D238): A public timing that can't work at zero is refused at load; where zero means something, it stays allowed.
- `configuration/values/removed-timings` [built] (D232): Eighteen fixed timings are no keys (`tick_interval`, `heartbeat_interval`, `lease_timeout`, `lease_period`, `read_back_window`, `read_back_interval`, `query_timeout`, `loop_stall_timeout`, `set_aside`, `listen_retry`, the three quiet-DAG timings, `refresh_interval`, `worker_connect_timeout`, `drain_report_period`, `memory_check_interval`, `handshake_timeout`); setting one fails as an unknown key.
- `configuration/values/per-crate-timings` [built] (D236, D239, D240, D241): Hidden timings reach each crate through its own struct with defaults (auth remembering and rechecks, Vault renewals, connection-test cancel grace, listeners' accept retry among them); `task-ctx` and `dag-ctx` read no configuration.

## defaults

- `configuration/defaults/cleanup-timeout` [built] (D235, D278, D497): A per-task cleanup without a timeout takes `[worker] cleanup_timeout` (unset: the shorter of 5 minutes and the room the termination grace leaves), a resource cleanup `[worker] resource_cleanup_timeout` (30 minutes a try).
- `configuration/defaults/parse-concurrency` [built] (D332): `[dags] parse_concurrency` is 4 concurrent parses, capped at the cores the agent may use; parsing takes no task slots.

## shown

- `configuration/shown/masked-at-source` [built] (D122): Each node supplies its own effective configuration to the API and the Deployments page, masking secrets before it leaves the process.
- `configuration/webserver/binds` [decided M5.5b] (D550): The webserver's three ports each listen on an address of their own: the API's on `[webserver] api_bind`, `schedr ui`'s on `ui_bind`, the postman's mailbox port on `mailbox_bind`, each `[webserver] bind` when unset.
