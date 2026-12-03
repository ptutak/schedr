# observability

## metrics

- `observability/metrics/prometheus-only` [built] (D386): schedr exposes Prometheus metrics and logs; no OpenTelemetry.
- `observability/metrics/waiting-reasons` [built] (D91): A waiting reason names the concurrency limit reached and its value; `schedr_tasks_waiting` labels by the limit's name.
- `observability/metrics/clocks` [built] (D448): Workers export their master-time sample's age, its round trip and streams ended for an older lease epoch; the master the attempts held for a replaced incarnation.
- `observability/metrics/watcher-hosts` [built] (D343, D387): The Workers page shows each watcher host's code hash, wait steps, threads, memory and losses; `worker_watcher_hosts_lost` by code; a lost host blames none of its wait steps.

## processes

- `observability/processes/report` [built] (D463): Each process reports its resident memory, CPU time and its container's memory and limit (a master in its row, a worker in its heartbeat with its parts: agent, fork servers, watcher hosts, tasks and its largest tasks; the webserver in `/deployment`).
- `observability/processes/samples` [built] (D464, DN4, DN5): The master keeps a sample per process a minute in `samples`, rolled up per 15-minute window into weighted averages and peaks; minute rows 24 h, rollups 30 days (hidden timings).
- `observability/processes/final-buckets` [built] (D492, DN7): The Metrics endpoints keep final buckets (ended 15 minutes ago) between requests, at most 64 keys.
- `observability/processes/masters` [built] (D123): Each running master heartbeats its row with its role and configuration; one that stops ages out.

## pages

- `observability/pages/problems` [built, unchecked] (D129, D130): The Deployments graph colours warnings yellow and errors red (unreachable webservers and lost workers errors; version mismatches, disconnected workers, reported warnings and import errors warnings); offline workers are grey and dashed, without problems.
- `observability/pages/attempt-metrics` [built] (D494, DN10): Throughput and start latency (p50, p95, nearest rank, `started_at` less `assigned_at`) come from the attempts table through `GET /api/v1/metrics/tasks`.
- `observability/pages/timelines` [built] (D542): A run and a DAG each have a timeline of what the master did and why, newest first, lossy by design: lines published only if their transaction commits, into a bounded ring stored in batches (unlogged on Postgres), the newest 500 per run and DAG kept.
