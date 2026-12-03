# async-tasks

## calls

- `async-tasks/calls/outside-a-dag` [built] (D49): Outside a DAG a plain call of an async task returns a coroutine; async cleanups and resource setups and cleanups are supported; background tasks left over are cancelled, their errors logged as warnings without changing the attempt's result.
- `async-tasks/calls/fn-in-tests` [built] (D319): Tests await an async task as `await task.fn(...)`, with the task's declarations in force, typed as the function's return type (`None` included).

## loop

- `async-tasks/loop/uvloop` [built] (D316): Async tasks and watcher hosts use uvloop whenever it imports, else asyncio; each async attempt logs its loop; `schedr[uvloop]` installs it.
