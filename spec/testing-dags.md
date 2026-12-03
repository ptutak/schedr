# testing-dags

## run-dag

- `testing-dags/run-dag/output-typed-object` [built] (D73): `run_dag` gives `TaskResult.output` typed as `object`, so a test narrows it before using its fields; `output_json` is typed `Json`.
- `testing-dags/run-dag/mapped-instances` [built] (D85): `result.tasks["fetch"]` is the whole mapped task, its output the gathered list; indexing it or `.instances` gives each instance's result.

## dags-test

- `testing-dags/dags-test/one-file` [built] (D117): `dags test` on a file parses that file alone, its directory the root, so imports from sibling files work; not configurable.
