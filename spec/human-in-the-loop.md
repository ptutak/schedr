# human-in-the-loop

## steps

- `human-in-the-loop/steps/held-by-master` [decided M7] (D283): `approve` and `ask` declare an `ask` step (question, answer schema, approvers, timeout) the master holds, without Python or a worker or watcher slot.
- `human-in-the-loop/steps/typed-answers` [decided M7] (D284): `approve` answers yes or no; `ask` takes a `Literal`, `Enum`, dataclass or pydantic model; the answer is the step's output, validated by the master against its schema.
- `human-in-the-loop/steps/rejected` [decided M7] (D285): A no ends an approval with `Rejected`, routable with `.on(Rejected)`; tasks after it through plain `>>` are skipped.
- `human-in-the-loop/steps/timeout` [decided M7] (D287): An ask step times out after its `timeout`, else `[ask] default_timeout` (7 days), ending `TimedOut`.

## answering

- `human-in-the-loop/answering/approvers` [decided M7] (D286): By default anyone who may trigger the DAG answers; `approvers` narrows to users or groups; `four_eyes=True` excludes the run's initiator.
- `human-in-the-loop/answering/where` [decided M7] (D288): Pending questions show in the UI (a Waiting for you list, a badge, the task panel's form), the CLI (`schedr runs answer`) and a `WAITING_FOR_ANSWER` notification through the configured channels.
- `human-in-the-loop/answering/final` [decided M7] (D289): An answer is final, recorded in the command log with who, when, what and an optional comment, shown in the task panel.
