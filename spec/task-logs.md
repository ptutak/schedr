# task-logs

## writing

- `task-logs/writing/streams-only` [built] (D514): A task (a plugin too) logs through stdout and stderr only; the protocol carries no log messages.
- `task-logs/writing/structured-lines` [built] (D514): One structured line format for every task kind: a JSON line (`schedr_log`, `level`, `message`, `fields`, `time`), shown with its level and fields and filterable; any other line stays plain. Python's root logger gets the handler unless the task configures logging itself.
- `task-logs/writing/stored-format` [built] (D514): `[worker] log_format` stores structured lines as JSON (`json`, the default) or readable lines (`plain`); downloads offer `json` (only when stored so) and `plain`.
- `task-logs/writing/big-logs` [built, unchecked] (D513, D514): A log too big to copy stays where it is, behind a link; an extension's own events (discovered, skipped, refused) are shown on its page.

## reading

- `task-logs/reading/live-tail` [built] (D23, D175): The live tail reads new bytes from the worker's range endpoint (`from`), the browser asking for each part while the attempt runs.
