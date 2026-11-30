"""The counter extension (decisions 536 to 539) in a DAG: its service and its typed plugin.

A Python task calls its service; its typed plugin takes an upstream output.

Its program, ``examples/extensions/counter/schedr-ext-counter``, runs both; its interface,
``counter/counter_api.py``, is what this file imports.
"""

from extensions.counter.counter_api import Count, counter, tally

from schedr import Dag, task

with Dag("counter_service", description="Python tasks calling the counter service, typed."):

    @task
    async def visit() -> int:
        """Counts a visit, through the worker; the service is found from this code."""
        counted = await counter.add("visits")
        return counted.value

    @task
    def seen() -> list[int]:
        """What a task saw."""
        return [1, 2, 3]

    @task
    def told(count: Count) -> str:
        """What the plugin counted."""
        return f"{count.name}: {count.value}"

    visit()
    told(tally(name="seen", seen=seen()).on(Count))
