# task-context

## context

- `task-context/context/identity` [built] (D84): `task_ctx` gives `task_id`, `try_number` and `map_index` (`None` unmapped) while a task runs.
- `task-context/context/async-calls` [built] (D315): Async tasks await `task_ctx.asecret`, `asecret_value` and `acleanup_handle`; the sync forms block the loop.
- `task-context/context/api` [built] (D356): `schedr.api` sends a task's or trigger's allowed requests through its agent to the master's API; outside a task it uses HTTP.

## params

- `task-context/params/schema` [built] (D133, D138): DAG JSON carries the parameters' type, JSON Schema and defaults; the master fills defaults, refuses unknown keys, validates with jsonschema (formats checked, no remote references; only supported keywords accepted at validation) and stores them tagged; Pydantic validators run when a task decodes.
- `task-context/params/size` [built] (D135): A run's parameters, defaults included, are at most 64 KiB of JSON, refused at trigger time (oversized defaults at parse time).
- `task-context/params/queued-kept` [built] (D137): A queued run keeps the values validated against its version; they aren't checked again at start.
- `task-context/params/formats` [built] (D139, D140, D141): Durations are ISO 8601 (weeks of seven days allowed, years and months refused, fractions of a second accepted); a whole number written `1.0` fits an `int`, stored as `1`.
- `task-context/params/masked` [built] (D134, D142): Parameters are shown masked, tasks getting the originals; refusals never quote values; the webserver refuses NUL before storing a command.

## channel

- `task-context/channel/socket-pair` [built] (D143, D146): Command tasks and their children inherit the datagram channel `SCHEDR_CTX_FD`; each caller passes one end of a fresh socket pair through `SCM_RIGHTS` and speaks length-prefixed JSON from a `hello`; at most 64 open connections; Linux and macOS.
- `task-context/channel/versions` [built] (D148): The agent accepts context protocol 1 whatever the schedr version; new requests and fields are additive, anything else a new protocol.
- `task-context/channel/dag-ctx` [built] (D144, D145): `schedr dag-ctx params get`/`run get` (with `--field`) print JSON as `--params` takes it; `schedr.script.dag_ctx` reads it on first use, decoding stored forms, `dag_ctx.params(Cls)` decoding strictly.
- `task-context/channel/unsafe` [built] (D147): Only `schedr-fd` relaxes `unsafe_code` to `deny`, for its one site duplicating the inherited descriptor close-on-exec; every other crate forbids it.
- `task-context/channel/schedr-ctx` [built] (D532): `schedr-ctx` takes `schedr task-ctx`'s arguments with the same output and exit codes, starting faster; the worker puts its own program's folder first on every task's `PATH`.
