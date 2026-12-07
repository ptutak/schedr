# outcomes

## routing

- `outcomes/routing/after-all-upstream` [built] (D345): A task starts after all its upstream tasks ended; acting on the first of several takes a `first_of` node.
- `outcomes/routing/branch-skips` [built] (D55): A branch returns downstream task handles; each unchosen edge counts as skipped for the target's trigger rule; an empty selection is allowed.

## mapped

- `outcomes/mapped/state` [built] (D75): An instance exhausting its retries, or a lane's upstream failing, ends the mapped task at once, cancelling its other instances (late results ignored); `NONE_FAILED` skips only when all instances skipped, `ALL_SUCCEEDED` when any did; zero instances succeed with `[]`.
- `outcomes/mapped/outputs` [built] (D77): A mapped task's output is stored per instance and assembled on read in map-index order, `None` for skipped ones.
- `outcomes/mapped/selection` [built] (D119, D120): `.on(...)` on a mapped output checks each element even across a whole edge; an `.on(...)` order edge from a mapped task is one edge per instance (`NONE_FAILED` taking any match, `ALL_SUCCEEDED` needing all; an empty mapping takes it).

## retries

- `outcomes/retries/exit-codes` [built] (D389): A command's declared exit code is a success, never retried; any other fails the attempt, retried as usual; no per-code rules.

## notifications

- `outcomes/notifications/events` [built] (D408, D409, D515, D547, DN18, DN20): `Notify` events: `RUN_FAILED` (the default set), `TASK_FAILED` (after the last retry), `TASK_RETRY`, `RUN_CANCELLED`, `RUN_SUCCEEDED`, `RUN_RECOVERED`, `TRIGGER_FAILING`, `LATE_CLEANUP_FAILED`, `RUN_STARTED` (with its reason), `EVENT_POSTED` (to DAGs listening), `EXTENSION_EVENT` (any plugin's declared events); no `WAITING_FOR_ANSWER` (human in the loop dropped).
- `outcomes/notifications/outbox` [built] (D410): A notification is a row written with the event it tells of, delivered by the master's sender at least once, retried with backoff until `[notifications] give_up_after` (24 h), then logged, counted (`notifications_failed`) and dropped.
- `outcomes/notifications/channels` [built] (D391, D411, D424, D426, D427): Channels are email (SMTP through lettre, `[notifications.smtp]`, the password only from its env variable; configured channels only) and a generic JSON webhook; server channels are `[notifications.channels.<name>]` with `type = "webhook"` or `"email"`; no Slack or Teams.
- `outcomes/notifications/bodies` [built] (D417, D419, D423, DN28): A webhook posts schedr's fixed JSON, or a template body: t-strings over `schedr.notify` placeholders in a DAG, `"{name}"` strings in the config, filled value by value by the master.
- `outcomes/notifications/dag-webhooks` [built] (D425): A DAG's own `WebhookChannel` URL must start with one of `[notifications] dag_urls` (empty by default: none allowed), checked at load, queueing and sending; no redirects for any webhook.
- `outcomes/notifications/delivery-rules` [built] (D420, D428, D429): One POST times out after `[notifications] timeout` (10 s); a 4xx (but 408, 429) drops it at once, the rest retried; `[notifications] ca_file` adds CAs.
- `outcomes/notifications/from-tasks` [built] (D421, D422): Tasks send `MESSAGE` notifications (`channel.send`, `schedr.api.notify`, `schedr task-ctx notify`) through the agent, returning once queued, at most `[notifications] max_per_attempt` (100) an attempt.
- `outcomes/notifications/links` [built] (D413): `[notifications] ui_url` is the base of links to the run and its logs; without it messages carry none.
- `outcomes/notifications/limits` [built] (D390, D415, D416): No long-running or SLA event, no throttling; a `schedr.toml` job's `notify` is an import error pointing to `Dag(notify=...)`.
