# python-api

## groups

- `python-api/groups/roots-and-leaves` [built] (D56, D97): `x >> group` links to the group's roots, `group >> y` from its leaves, computed once the DAG is written; a dependency on an empty or cyclic group is a parse error naming where it was written.
- `python-api/groups/in-dag-json` [built] (D64): DAG JSON has a top-level `groups` list and each task's innermost group; the master checks membership, parents and cycles.
- `python-api/groups/branch-ends` [built] (D94): A group ending in a branch connects to following tasks by order edges, each applying its own `run_if`.

## typing

- `python-api/typing/values` [built, unchecked] (D57): Type checkers read task calls as their declared values (data-free calls as handles); `schedr.Data` and `schedr.pydantic.Model` give typed DAG operations; plain outcome classes need `schedr.on` and get a `TypingHint`; `make lint` checks examples and typing fixtures with mypy strict and basedpyright.

## mapping

- `python-api/mapping/json` [built] (D69, D79): DAG JSON keeps fixed arguments in `arguments` and the varying ones in `expand` (`product`, an ordered list, the first written varying slowest; or `kwargs`, a list of dicts).
- `python-api/mapping/instances` [built] (D74): Every task has a `map_index = -1` row (the whole task for a mapped one); expansion makes instances `0..N-1`, each with its own retries and cancel.
- `python-api/mapping/lanes` [built] (D70): An element-wise mapped lane expands after its upstream does, instance i waiting for upstream instance i; any other edge or reference to that upstream makes it a barrier; `.on(...)` narrows per instance.
- `python-api/mapping/elements-sent` [built] (D76, D118): The master sends each instance its elements under `$expand` (and their outcomes under `$expand_outcomes`), never the whole list; elements holding t-strings, `dag_ctx`, parameters or secrets are sent stored and built by the instance's runner; a non-dict `expand_kwargs` element fails its instance (`input_mismatch`).
- `python-api/mapping/unmapped-limit` [built] (D90): `max_active_per_run` set directly on an unmapped task gives a parse warning, not when inherited from `StepDefaults`.

## commands

- `python-api/commands/shell-strings` [built] (D99): A shell-string command holds no placeholders (refused by the loader, master and agent); values go in an argument list or env.

## triggers

- `python-api/triggers/calendars` [built] (D388): A business calendar is written as a Python event trigger; schedules have no `exclude=` dates.
