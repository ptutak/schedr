# wait-steps

## host

- `wait-steps/host/one-code-set` [built] (D320, D334): A watcher host is a spawned process holding one interpreter and set of root copies, new code getting a new host; it stops when its last watcher ends; its working folder is the worker's log folder, its environment the allow-list plus `pass_env`; `memory_budget` covers all of a worker's hosts.
- `wait-steps/host/moves-to-new-code` [built] (D320, D335): A poke moves to new code between calls when the new host can prepare it, keeping its deadline and retries, else stays on the old with a logged reason; full-control sensors stay until they end.
- `wait-steps/host/no-processes` [built] (D336): A wait step can't start a process or thread: author code creating one is refused at definition; at run time process creation is refused in the step's context (but `platform`, `ctypes.util`, `uuid`), library threads and `asyncio.to_thread` allowed. Not a sandbox.
- `wait-steps/host/to-thread` [built] (D337, D339): A step's `asyncio.to_thread` calls are tracked and stopped at its cancel or end, a stuck thread ending with its host; library threads are allowed, logged when alive at step end.
- `wait-steps/host/blocking` [built] (D338, D341, D342): A step blocking its loop, holding a stuck thread or ignoring cancel gets a strike, blamed when identifiable; `[watchers] switch_off_after` strikes in a row switch it off (a success clears them; a command or new code switches it on); a host's crash or memory kill blames none, each lost attempt using a retry.

## steps

- `wait-steps/steps/deadline` [built] (D321, D478): `max_wait` counts from the instance's first start across retries and moves, on the master's wall clock from the time stored with the wait; running out ends it `TimedOut`.
- `wait-steps/steps/options` [built] (D323, D325, DN114): Wait steps take `max_wait` (tasks `timeout`; giving the other kind's key is an error, but a task with `parcels=` takes both: `max_wait` for its Parcels, `timeout` for its attempts), no cleanup options, preload or `fresh_process`; `StepDefaults` supplies both kinds' settings; limits follow step, group, DAG, then `[sensors] default_max_wait`.
- `wait-steps/steps/waited` [built] (D324): A wait call reads as `Waited[T]` (its value or `TimedOut`); `.on(T)` selects the value, `.on(TimedOut)` the timeout; plain `>>` runs on the value.
- `wait-steps/steps/timed-out-grey` [built] (D344): A timed-out wait step is grey, says `TimedOut` and leaves its run successful.
- `wait-steps/steps/overruns` [built] (D458): A sensor poke's calls never overlap; a call past `every` is an overrun, the poke failing (`PokeTooSlowError`) after `[watchers] poke_overruns` (3) in a row or one call at three times `every`; a trigger poke's call past `every` is an error on its status.
- `wait-steps/steps/plain-def` [built] (D489, DN6): `@sensor.poke` and `@trigger.poke` take a plain `def` too, run on the host's threads within the call's window; `@sensor`, `@trigger` and the `wait_for=` forms stay `async def`.
- `wait-steps/steps/handed-kind` [built] (D559): What a waiting sensor or trigger was handed, and what a sensor last answered `NOT_YET` to, is stored with its kind (a run, an event or a Parcel) as it is handed; retries, retention and the trigger's progress read that kind and never guess it.

## master-ended

- `wait-steps/master-ended/first-of` [built] (D347, D393): `first_of` yields the first taken edge's value, `at_least(n, ...)` the first n in completion order (`with_winner=True` with IDs); losers keep running, a failed loser still failing the run.
- `wait-steps/master-ended/first-of-drawn` [built] (D351): The graph boxes `first_of`'s options with a dashed edge to the node, the winner highlighted.
- `wait-steps/master-ended/delay-until` [built] (D355, D392): `delay` waits from the first try's start (a retry waits the rest), `until` for a planned-time offset or an aware datetime; both return when they end; there is no by-deadline wait.
