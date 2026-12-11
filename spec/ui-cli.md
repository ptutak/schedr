# ui-cli

## rendering

- `ui-cli/rendering/rust-htmx` [built] (D26): The UI is rendered in Rust (Askama templates) with htmx, its assets embedded in the binary, no JavaScript build.
- `ui-cli/rendering/svg` [built] (D22, D30, D466, DN3, DN22, DN24): Graphs and charts are SVG drawn by the server (no chart library): the DAG graph by its own layered layout, top to bottom; hover values from `<title>`; up to 20 series colours (the first eight checked for colour blindness); lines drawn across up to five empty steps; no phone layout.
- `ui-cli/rendering/live` [built] (D34, D38, D175): Live events name the changed run, DAG or workers and the page re-renders from the API (Postgres NOTIFY, on by default via `[database] change_notifications`; SQLite polled about each second; off, refreshed every 15 s); a SharedWorker shares one stream per browser.
- `ui-cli/rendering/docs` [built] (D28): Images carry the built docs; the UI and standalone serve them at `/docs`.

## pages

- `ui-cli/pages/run-graph` [built] (D31, D65, D83, D262, D272, D290, D291, DN99): The run graph boxes task groups, shows one node per mapped task (its instance count and states), draws resources as caps in a box to the left; task details open in a panel beside it (`?task=`). It pans and zooms as the postman map and the Deployments page do (decision note 98): a drag from anywhere, the wheel, buttons to zoom in, zoom out and fit, the keys + - 0 and the arrows over it, a double-click on a group zooming to it; a click on a task still opens its panel.
- `ui-cli/pages/output` [built] (D33): The UI shows the last 64 KiB of a task's pretty-printed output, marked as cut, the whole downloadable.
- `ui-cli/pages/runs-merged` [built] (D32, D517, DN23, DN39): The Runs and DAGs pages merge the UI's deployments, 50 rows a page with numbered pages (no total), filters kept in the address; every deployment's runs move by cursor (Newest, Previous, Next, Oldest).
- `ui-cli/pages/dags-filters` [built] (D500): The DAGs page filters by name, trigger switch (remembered in a cookie), kind and tag beside its column titles, sortable A to Z; the Runs page by DAG name part, state and deployment.
- `ui-cli/pages/dag-page` [built] (D96, D457, D461, DN126): The DAG page shows its trigger's kind (`Schedule`, `Run of`, `Chained`, `Event`, `Parcels`, `Manual`), its concurrency limits with current counts, one row of actions (Trigger, Backfill, Pause or Unpause, Restart only for a trigger stopped, failing or stuck, Skip run); a DAG without a trigger has no Pause.
- `ui-cli/pages/dag-accepts` [built] (D551, DN126): The DAG page shows what it takes from other deployments: Messages, each event name or prefix, where (its trigger or a wait step) and from which senders; Parcels, each depot it reads with its senders and key, and its `Parcel` nodes' reply boxes, read or not. The DAGs page shows a `messages` badge beside the trigger of a DAG taking messages; a Parcels trigger is named by its kind.
- `ui-cli/pages/import-errors` [built, unchecked] (D66, D67, D68): An Import errors page lists each root's current parse's failed files (worker, time, exception, traceback) across deployments; parse warnings stay in `dags check`.
- `ui-cli/pages/deployments` [built] (D121, D128, D462, DN96, DN98): The Deployments page draws the UI as a node of its own, linked to nothing, its panel with its configuration a click away; its deployments, with links for the database and gRPC inside each; each deployment's buses and postmen as `messages/page/*` say; panels with details and configuration as TOML; and a Status block per deployment above it (masters, workers, slots, problems, versions, memory with a 24 h sparkline); its graph panned by dragging and zoomed by the wheel, with buttons to zoom in, zoom out and fit the whole graph in view, and the keys `+`, `-`, `0` and the arrows.
- `ui-cli/pages/metrics` [built] (D465, D467, D491, D499): A Metrics page charts each deployment's processes' memory (whole, including tasks; split by kind) and CPU over 1 h to 30 days, ended processes folded into one line, attempts ended and start latency below; a task's Memory tab charts its last 30 attempts' peaks.

## actions

- `ui-cli/actions/confirm` [built] (D35): An action opens a dialog saying what will happen; its result shows pending, applied or rejected with the master's reason.
- `ui-cli/actions/idempotency` [built] (D126): The webserver stores one command per Idempotency-Key and person (another command under it: 422); the CLI makes a key per command, the UI one per dialog kept until delivery is certain; both try at most three times with it.
- `ui-cli/actions/trigger-form` [built] (D149, D150, D151, D152, D159): The webserver describes the trigger form (the UI never reads JSON Schema): secret fields are empty password inputs (defaults withheld), optional ones have a `none` box, complex ones a JSON box; a form whose fields or defaults changed is refused.

## access

- `ui-cli/access/no-sessions` [built] (D24, D39): schedr keeps no users, sessions or admin role: Basic auth uses the browser's credentials (a users file for labs), proxy-header auth the proxy's session; UI POSTs need a matching `Origin` or `Sec-Fetch-Site`.
- `ui-cli/access/forwarded-identity` [built] (D36, D40, D41): The UI forwards the person's name; a webserver trusts it only from a proven UI (mTLS with the UI's certificate name in app mode, the guarded mesh port, a shared token otherwise, in-process in standalone); the UI and webserver use the same auth mode, or the webserver `none`.

## api

- `ui-cli/api/mapped` [built] (D71, D80, D81, D82, D86): Mapped instances are rows identified by `map_index` (`-1` the whole task, listed first); output without `?map_index` is the gathered list; attempts, logs and retry need an index; the CLI takes `--map-index N`.
- `ui-cli/api/sensors-resources` [built] (D340): Sensors and resources have endpoints of their own; resources show inside a run's detail.
- `ui-cli/api/dag-accepts` [built] (D551): A DAG's view in the API carries `messages` and `parcels`, what its current version takes from other deployments, as the DAG page shows them.
