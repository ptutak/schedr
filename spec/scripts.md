# scripts

## roots

- `scripts/roots/toml-in-the-agent` [built] (D293): The Rust agent checks every `schedr.toml` key and builds standalone jobs as one-task DAGs; Python never reads TOML: during a parse `ScriptOperator` asks the agent for checked declarations over the runner socket.
- `scripts/roots/names` [built] (D299): A script root and a DAG root of the same name stop startup naming both paths; `[scripts.roots]` can rename a script root.
- `scripts/roots/missing-withdraws` [built, unchecked] (D303): A worker lacking a script root a DAG root needs withdraws that DAG root (neither parsing nor running it) and warns; the master leaves out script roots no live worker reported after a five-minute grace.
- `scripts/roots/sent-to-workers` [built] (D304): Parsed files record the script roots they asked for, missing ones too; the master sends each DAG root's current uses at registration and on change, kept across restarts.
- `scripts/roots/hash` [built] (D301): A DAG root's reported hash folds in the hashes of the script roots its last parse used: a script change re-parses its DAGs, tasks using both roots' parsed versions.

## from-a-dag

- `scripts/from-a-dag/reparse` [built, unchecked] (D294): A script root's change re-parses the DAGs whose `ScriptOperator`s refer to it; workers run scripts at the script root hash the master expects.
- `scripts/from-a-dag/missing-is-import-error` [built] (D295, D306): A parsing worker without a script root a DAG uses reports an import error naming it; outside a parse `ScriptOperator` only records its reference, `schedr dags check` checking it against `SCHEDR_SCRIPT_PATH`.
- `scripts/from-a-dag/overrides` [built] (D302): `ScriptOperator` `args` replaces the declared list, `env` merges (the operator's values winning), `secrets` adds to the declared ones.
- `scripts/from-a-dag/resources` [built] (D312, D313): `ScriptResource` and `cleanup_script` refuse declared outcomes (`cleanup_script` also a cleanup); cleanup settings override the declaration, then DAG defaults (3 retries, 30 s apart, no timeout, the setup's queue); `cleanup_*` without a declared cleanup is a parse error.
- `scripts/from-a-dag/cleanup-rejection` [built] (D314): A worker missing a task cleanup's interpreter or script rejects the task (rejection 3 or 5); a moved or recovered cleanup needs only what the cleanup runs.

## jobs

- `scripts/jobs/unscheduled` [built] (D296): A declaration without a schedule is no DAG, used only through script operators and resources; only `script` and `interpreter` are required, DAG-level keys are errors.
- `scripts/jobs/task-name` [built] (D300): A standalone job's one task has the job's name (letters, digits, `_`, `-`; otherwise an import error).
- `scripts/jobs/params` [built] (D310): Job parameters are typed from their TOML defaults (string, integer, float, boolean, date, offset-free datetime in the job's zone, homogeneous list, table); empty or mixed lists, empty tables and dateless times are import errors naming the key.
- `scripts/jobs/outcomes` [built] (D311): Declared outcomes set successful exit codes; an outcomes enum replaces them and enables routing and `.outcome`; without one only `DefaultOutcome.SUCCESS` can be routed on.
