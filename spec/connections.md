# connections

## defining

- `connections/defining/functions` [built] (D53, D180, D183): A connection is defined when its module loads, outside a DAG, by a generator function or a typed connection (`HTTP('billing_api', ...)`, the name first) taking secrets and literals; run-specific values reach a task through its arguments or `dag_ctx`.
- `connections/defining/declared` [built] (D179): Tasks and operators declare the connections they open (`connections=`); the agent renders only those; an undeclared name warns on the DAG, fails `dags check` and fails the attempt before code runs.
- `connections/defining/size` [built] (D181): A file defining connection values over 1 MiB fails to import, the SDK and the master both enforcing it.
- `connections/defining/invalid-dag` [built] (D182): A file that imports but has an invalid DAG still defines its connections; one failing to import defines none.
- `connections/defining/clients` [built] (D53, D174, D317, D318): One definition gives sync and async clients where its type supports both: HTTP (httpx) and Mongo (pymongo) both, SQL async on Postgres only (psycopg), SSH sync, Generic a dict; clients are optional extras, `schedr[connections]` installing all.
- `connections/defining/image` [built] (D212): The base image has every connection type's Python client and command-line tools.

## tls

- `connections/tls/sql` [built] (D187, D196): SQL takes libpq's `sslmode` vocabulary for Postgres, MySQL and MariaDB, `verify-full` by default, a PEM `ca_cert` or the system CAs; no TLS needs `sslmode=disable`.
- `connections/tls/credentials` [built] (D188): SQL and Mongo take separate user and password (passed as keywords) or URL t-strings (substitutions percent-encoded and masked in both forms); both at once are refused at load.
- `connections/tls/mongo` [built] (D189, D206): Mongo uses verifying TLS by default; login uses the URI's `authSource`, then its path database, then `admin`; `database=` selects only the task's database.
- `connections/tls/ssh-http` [built] (D174): SSH requires known hosts unless explicitly disabled; HTTP supports bearer and basic auth, headers, CA and client certificates.

## commands

- `connections/commands/variables-and-files` [built] (D184, D190, D192): A `CommandOperator`'s connections reach the command as `<PREFIX>_...` variables and agent-written files (secrets in the files, masked in logs), at start (a dict) or at run time through `task-ctx connection NAME --env P` (a list); files are 0600 and removed when the attempt ends.
- `connections/commands/tool-files` [built] (D191, D194, D195, D197): Tools get verifying defaults: a Postgres URL naming its `.pgpass` (no password), one MySQL/MariaDB option file, a Mongo tools config (0600 YAML, the password apart), curl's config naming the CA file.
- `connections/commands/storage` [built] (D201): Command connection files go under `/dev/shm/schedr-<uid>/<data hash>/<worker>/` (`[worker] connection_dir` overrides, the data directory the fallback); startup refuses unsafe paths (real, user-owned, 0700) and sweeps old files.

## checks

- `connections/checks/on-a-worker` [built] (D174, D193): Checks and tests run on a connected, active worker matching the root's current parse hash (fewest attempts, then name; `--worker` picks an eligible one; draining or drained refused); a check without a name covers the root.
- `connections/checks/test` [built] (D198, D199, D200): `connections test` opens and closes a connection (running its check if it has one), beside tasks without a slot, one at a time per worker, timing out after 60 s (`--timeout`) from its arrival at the worker.
- `connections/checks/testing` [built] (D174, D185): `task_context` injects client objects, `run_dag` calls the real connection function; the clients are tested against real servers in containers.

## pages

- `connections/pages/dag-page` [built] (D207, D208, D209, D210): The DAG page lists its connections from `GET /api/v1/connections` with Check all (renders on a worker, checks secrets, no login) and a Test per row (a real login, confirmed first, anyone signed in); results live on the page until it is left.
- `connections/pages/across` [built] (D211): `/connections` groups every root's connections by deployment; `GET /api/v1/connections` lists names, types, files and declarers without values.
