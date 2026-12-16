# state

## database

- `state/database/nul` [built] (D114): The database layer replaces NUL with U+FFFD in every string and key of JSON it writes.
- `state/database/ids-checked` [built] (D558): A stored DAG or task ID is checked as it is read; one that isn't valid is an error of the data, as any other stored value that doesn't read.
- `state/database/waits-at-start` [built] (D496): A master, webserver or standalone that can't reach its database at start waits for it, trying every `SCHEDR_HIDDEN__WEBSERVER__SCHEMA_RETRY` (5 s), `/readyz` "starting", warning where it looks and why (never the user or password) at once and each minute; a wrong password, TLS setting or URL exits at once.
- `state/database/prepared` [built] (D503): `[database] prepared_statements` (on): on Postgres each query is prepared once per connection and kept (at most 100); off, each is an unnamed statement, for a transaction-mode pooler.
- `state/database/instance-reason` [built] (D78): `task_instances.reason` records a failure without an attempt (`max_instances` exceeded, a non-list expanded).

## retention

- `state/retention/defaults` [built] (D432, D433): `[retention]` holds the ages only: `runs`, `outputs` and `events` 90 days (`outputs` and `events` following `runs` when only it is set), `commands` 365 days, `"forever"` turning one off; its pace is hidden (`SCHEDR_HIDDEN__MASTER__RETENTION_INTERVAL` 1 h, `__RETENTION_BATCH` 100 runs).
- `state/retention/kept-runs` [built] (D430, D440): Never deleted: unfinished runs; per DAG its newest scheduled run, its newest run of any kind, its last that ended success or failed, its successful manual and backfill runs catchup counts as done; any run an open `TriggerDagOperator` waits for, and any run or posted event a waiting step or trigger was handed; a removed DAG's until its removal is as old as `runs`.
- `state/retention/named-events` [built] (D434, DN58): Posted events go after `[retention] events` by when they were posted, what triggers passed of them with them; the inbox's messages go after `[messages] inbox_max_age`.
- `state/retention/parent-link` [built] (D431): A chained run's `parent_run_id` is cleared when its parent is deleted; `triggered_by` still names it.
- `state/retention/output-gone` [built] (D435): An output retention deleted answers 410 "output deleted by retention"; 404 means there never was one.
