# airflow

## tool

- `airflow/tool/rewrite-checked` [decided M6.2] (D470): `schedr airflow migrate <paths> --out <dir>` rewrites Airflow DAG files once into native schedr DAGs with LibCST (comments, layout, functions kept), never in place; each converted DAG is checked against the original (imported through a recording stub) by the paths a run can take, its schedules, retries and timeouts, a difference reported. LibCST is the `schedr[migrate]` extra.
- `airflow/tool/two-modes` [decided M6.2] (D471): The tool takes `--airflow 2` or `--airflow 3`, always given, never guessed; an import contradicting the mode stops that file; the report names each file's mode.
- `airflow/tool/no-layer` [decided M6.1] (D475): There is no Airflow look-alike API (`schedr.airflow` dropped): converted DAGs have no runtime tie to Airflow; the native API never changes for Airflow.

## converts

- `airflow/converts/what` [decided M6.3] (D472): Converted: `DAG`/`@dag`, `@task`, the Bash, Python and Empty operators, dependencies, schedules, `default_args`, retries, timeouts, params, groups, mapping, branching, short-circuit, exact trigger rules, Jinja in commands, XCom pulls, sensors, `TriggerDagRunOperator`, `email_on_failure` where exact; anything without an equivalent stays under `# schedr-migrate: TODO`, listed in a per-DAG report (Markdown and JSON).
- `airflow/converts/emulation` [decided M6.3] (D473): Where Airflow has a form the native API lacks, the tool writes native constructs taking the same paths (an `all_done` leaf as a resource's cleanup, `run_if` as a short-circuit), exact ones only.
- `airflow/converts/connections` [decided M6.5] (D474): Exported Airflow connections and Variables become schedr connections and secrets; provider operators aren't converted at first, only counted in the report.
