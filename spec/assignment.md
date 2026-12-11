# assignment

## limits

- `assignment/limits/versions` [built] (D87): `max_active_per_run` comes from each run's own DAG version; `max_active_tasks` and `max_active` from the current one.
- `assignment/limits/instances` [built] (D89): Each mapped instance counts toward all three task limits; the whole-task `-1` row doesn't.
- `assignment/limits/no-override` [built] (D95): Concurrency limits change only with the code: no API or CLI override.
- `assignment/limits/counts` [built] (D88): The master counts running, cleaning-up and assigned-not-started instances per DAG and task in memory, rebuilt from the database at start.

## order

- `assignment/order/oldest-first` [built] (D384): Eligible tasks are assigned oldest-ready-first; no priorities or fairness between DAGs.
- `assignment/order/cap` [built] (D481): A round stops visiting ready tasks once it made `ASSIGNMENTS_PER_ROUND` assignments; the rest get a pending reason ("waiting for a round with room"), at most 500 a round.

## round

- `assignment/round/parts` [built] (D506): A round handles the workers' results, then the Scheduler, Prepare and Assign every time; Commands, Expire and Rest only when due (once a tick, Commands also at once on an announced command, all in a master's first round after leading).
- `assignment/round/lock` [built] (D469, D480, D483): The round takes the core lock per part and batch, letting go between them; reads before the lock are only what the round alone writes.
- `assignment/round/probe` [built] (D502): Each round starts with one probe statement saying which of its reads would find anything, a read it said no to skipped; a write after it makes the master run another round after `round_gap` (50 ms); the tick is 1 s.
- `assignment/round/set-based` [built] (D482): A round finds its switched-off and out-of-time wait steps with one query each, and claims a batch of assignments with statements over the batch; a failed batch is assigned one by one.
- `assignment/round/started-at` [built] (D490): `Started` carries the task's start in master time as the worker estimates it; the master records it as `started_at`, bounded by the assignment and the message's arrival.

## queue

- `assignment/queue/worker-queue` [built] (D509, DN13): A worker holds assigned tasks past its slots, ceil(slots x `SCHEDR_HIDDEN__WORKER__QUEUE_FACTOR` (0.5)) deep, unless `[worker] queue = false`; the master fills free slots first, then queues where there is most room, never moving a queued task.
- `assignment/queue/give-back` [built] (D509, DN13, DN127): Every `WORKER__QUEUE_CHECK_INTERVAL` (1 s) a worker whose queue head is older than the cluster's slow-equals (the median head age of workers with a queue times 3, at least 1 s) gives back its tail task, withdrawn without a retry, only while another worker's last heartbeat reports a free slot (else the master answers 0: nothing is slow); a cancel gives a queued task back withdrawn, a drain the whole queue.

## extensions

- `assignment/extensions/offered` [built] (D527, D529): An extension task goes only to workers of its queue offering its extension's name and version; nobody offering it, it waits with a reason naming both and ends `unschedulable` after 10 minutes (hidden).
