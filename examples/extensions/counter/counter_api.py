"""The counter extension's interface (decisions 537 to 539): what DAGs import, nothing else.

Its types, its service as a typed shell (the implementation and its dependencies stay in the
extension's program, ``schedr-ext-counter``), and its typed plugin:

- ``counter``, the service, one per worker: ``await counter.add("runs", by=2)`` from a Python
  task, a sensor or a trigger, the worker calling it on the task's behalf;
- ``tally``, the plugin: ``tally(name="runs", seen=upstream())`` in a DAG makes an extension task
  whose arguments are its function's, constants or upstream outputs.
"""

from typing import Protocol

# Not `schedr`'s: the plugin imports this module at each attempt, `schedr_extension` alone.
from schedr_extension import Data, ExtensionChannel, connect_service, create_plugin


class Count(Data):
    """A counter's value after a call."""

    name: str
    value: int


class Empty(Data):
    """Nothing was counted: the plugin's other outcome."""

    name: str


class CounterApi(Protocol):
    """The counter service's methods, as its callers see them."""

    async def add(self, name: str, by: int = 1) -> Count:
        """Adds ``by`` to the counter ``name`` and gives its value."""
        ...

    async def read(self, name: str) -> Count:
        """The counter ``name``'s value."""
        ...


counter = connect_service(CounterApi, name="counter", versions=["1.0"])


async def report(channel: ExtensionChannel, name: str, seen: list[int]) -> Count | Empty:
    """The plugin: counts what an upstream task saw, through the worker's log.

    Args:
        channel: The worker's channel.
        name: The counter.
        seen: What an upstream task saw.

    Returns:
        ``Count`` with how many it saw, or ``Empty`` when it saw none.
    """
    await channel.status("counting", progress=1.0)
    if not seen:
        return Empty(name)
    return Count(name, len(seen))


tally = create_plugin(report, name="counter", versions=["1.0"])
