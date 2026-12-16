# triggers

## running

- `triggers/running/hidden-sensor` [built] (D348): A trigger runs on a watcher slot as a hidden sensor, without a graph node or attempt; its events are acknowledged once stored; it resumes from its bookmark and restarts on code changes.
- `triggers/running/state-in-database` [built] (DN51, DN52, DN53): A trigger's state is the database's (the master's memory of its slots rebuilt from it); a trigger run is let go by one rule in the trigger loop only (its process said it stopped, or nothing vouched for it for the hold), reading what its worker handled as tasks do.
- `triggers/running/failures` [built] (D349): A poke's error keeps the bookmark; a generator that returned stops until its code or version changes; queue limits and idle restarts apply, strikes and consecutive errors kept.
- `triggers/running/cancel-grace` [built] (D522): `[triggers] cancel_grace` (5 s) is the time between SIGTERM and SIGKILL for every stop of a trigger; a lost worker's trigger is placed elsewhere only after it, so one never runs twice; tasks and wait steps keep `[master] cancel_grace` (30 s).
- `triggers/running/loop` [built] (D486): The trigger pass runs in its own loop beside the round, woken by a write in this master, a posted event its triggers wait for, a stored moment (`next_fire_at`) come or unknown, a trigger's state changing, or the next tick after a failure; at most one pass every 50 ms, skipped when no trigger is on or running.
- `triggers/running/handed-other-kind` [built] (D559): A trigger whose `wait_for` changed to another kind passes over the item it was handed, saying that it no longer waits for that kind; its next call gets an item of the new kind.

## switch

- `triggers/switch/row` [built] (D459): A DAG whose current code has a trigger has a `dag_triggers` row (its kind, `paused`, `live_since`), none otherwise; a new trigger or a new kind is stored paused, another of the same kind keeps the switch; pause and unpause are refused without one; `trigger_state` is `paused`, `active` or null.

## events

- `triggers/events/named` [built] (D354): `EventNamed` events trigger DAGs or are waited for by nodes, sensors and trigger functions; a wait matches events posted since its run was created; a trigger starts at most one run per name and key.
- `triggers/events/names` [built] (DN60): An event name is ASCII letters, digits, `-`, `.` and `_`, at most 200 bytes, no `.` at either end, no empty segment.
- `triggers/events/batches` [built] (D352): `@trigger.poke(batch=...)` gathers a window in Python and stores each item; one run gets only its new items as `list[Event[T]]`, keyed by the last; the bookmark advances to the window's last key.
- `triggers/events/wait-parked` [built] (D487): A `wait_for` step the master holds is parked until its `max_wait` deadline (`look_at`), named by what it waits for (`waits_dag`, `waits_event`); that run or task ending or that event posted wakes it.

## tools

- `triggers/tools/endpoints` [built] (D350): The API and CLI show, restart and switch on triggers and list their events; manual runs supply an event; test helpers and the DAG page show trigger events.
- `triggers/tools/run-of-cycles` [built] (D394): A cycle of DAGs started by `trigger=RunOf(...)` isn't detected (the docs warn); operators' cycles are.
