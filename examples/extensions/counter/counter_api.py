"""The counter extension's interface (decisions 537 to 539, DN48): what DAGs import, no code.

Its types, its service's methods and its plugin's function, signatures only: the implementation
and its dependencies stay in the extension's program, ``schedr-ext-counter``, checked against
these at its start:

- ``counter``, the service, one per worker: ``await counter.add("runs", by=2)`` from a Python
  task, a sensor or a trigger, the worker calling it on the task's behalf;
- ``tally``, the plugin: ``tally(name="runs", seen=upstream())`` in a DAG makes an extension task
  whose arguments are its function's, constants or upstream outputs.
"""

from typing import Protocol

# Not `schedr`'s: the plugin imports this module at each attempt, `schedr_extension` alone.
from schedr_extension import Data, ExtensionChannel, connect_plugin, connect_service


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


class Report(Protocol):
    """The plugin: counts what an upstream task saw; `Empty` when it saw none."""

    async def call(self, channel: ExtensionChannel, name: str, seen: list[int]) -> Count | Empty:
        """Its function: the channel, then what a task gives it."""
        ...


tally = connect_plugin(Report, name="counter", versions=["1.0"])
