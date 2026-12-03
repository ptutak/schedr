# code-delivery

## parsing

- `code-delivery/parsing/which-files` [built] (D305): Python files holding the bytes `schedr` are parsed; others are shipped and hashed but skipped; unreadable files are parsed to report the error; `dags check` follows the same rule, reporting skipped files.
- `code-delivery/parsing/processes-and-imports` [built] (D326, D329): Each parsed file runs in its own process under an ordinary module name, tasks importing it the same way; dots in file or folder names are refused; a DAG belongs to the module running its `with` block.
- `code-delivery/parsing/held-on-failure` [built] (D72): A non-transient file error (InvalidDag, InvalidPath, ParseResultTooLarge, an import error) holds every DAG of the file: no runs, manual triggers refused, queued runs waiting, running ones finishing, missed fire times following catchup after repair; ParseTimeout and RunnerDied hold nothing, retried from 30 s doubling to 10 min on another worker preferably; holds are shown in the API, UI, CLI, metrics and logs.
- `code-delivery/parsing/recorded` [built] (D93): Each parsed file records the worker and time that parsed it.
- `code-delivery/parsing/dot-ids` [built] (D127): A DAG ID can't be `.` or `..`; a file defining one gets an import error.
- `code-delivery/parsing/ambiguous-imports` [built] (D328): A top-level name duplicated across roots or shadowing a standard, installed or preloaded library fails the conflicting file and the files importing it, explained; other files go on.

## roots

- `code-delivery/roots/read-only-copy` [built] (D102): The agent copies the scanned roots into its data directory and hashes the copy; parses and tasks import from that read-only copy, no bytecode; unused copies are removed.
- `code-delivery/roots/hash-includes-roots` [built] (D327): The other DAG roots on a root's path fold into its reported hash, so editing any reparses the others; a lone root keeps its plain hash.
- `code-delivery/roots/standalone-paths` [built] (D488): `schedr standalone --dag-path PATH --script-path PATH` (repeatable, `.` allowed) replace `SCHEDR_DAG_PATH`/`SCHEDR_SCRIPT_PATH` and the file's paths.
- `code-delivery/roots/local-checks` [built] (D330, D331): `dags check` reads the same `.schedrignore`-filtered copy as `dags test` and workers; a named file or folder inside a root keeps that root's module path.

## versions

- `code-delivery/versions/newest` [built] (D113): A worker moving to an unseen hash, or one recorded before the hash it left, makes that hash the newest; moving to a later-recorded one is catching up; a revert while the master was down isn't seen as a switch.
- `code-delivery/versions/conflict-kept` [built] (D107): When the stored version of a conflicting DAG belongs to a removed file, the conflict stays until the remaining file imports, warned in the master's log.
