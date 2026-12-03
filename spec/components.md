# components

## roles

- `components/roles/one-leader` [built] (D382): A deployment has one leading master and standbys ready to take over; scheduling is never sharded across leaders: more load means more deployments.
- `components/roles/ui-role` [built] (D21): `schedr ui` is a role of its own federating any mix of distributed deployments and standalones through their JSON APIs; standalones may run `--no-ui`, proving the UI's calls by a shared token; webservers still serve the API.
- `components/roles/no-dag-dirs-warns` [built] (D476): A worker or standalone with neither DAG directories nor script roots warns at start ("no DAG directories", naming `SCHEDR_DAG_PATH` and `[dags] path`) and still serves.

## master

- `components/master/not-leading` [built] (D297, D452): A master not leading answers 503 on `/readyz` and refuses worker streams with UNAVAILABLE, naming the lease holder and when its lease expires.
- `components/master/wakes` [built] (D42, D43, D506): Besides its tick, the master's round is woken by a worker's `Finished` (at most one every `SCHEDR_HIDDEN__MASTER__TASK_ROUND_GAP`, 10 ms) and by a command's notification; a new worker's registration waits for the next tick.
- `components/master/turn-snapshot` [built] (D451): A worker turn's message group takes one memory snapshot for its rollback, not one per message.
