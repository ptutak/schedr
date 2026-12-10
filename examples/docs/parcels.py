"""An order sent to another deployment, taken there once, and answered.

`send_order` sends a Parcel to the `orders` depot of `acme-eu/prod-eu` and waits for its reply.
`take_orders`, in that deployment, starts a run for each order and answers it. Run alone, as
`dags test` does, no postman carries anything: the Parcel isn't delivered within its 3 s,
`TimedOut`, which `undelivered` reports, and the wait for its reply is skipped. Sending needs
`[messages] sender` (examples/parcels.toml gives one).
"""

from datetime import timedelta

from schedr import Dag, Depot, Parcel, ReceivedParcel, TimedOut, dag_ctx, task, wait_for
from schedr.types import Json

# Declared once in a deployment; each DAG reading it imports it.
orders = Depot("orders")


@task
def handle(order: ReceivedParcel[Json]) -> str:
    """Handle an order: the Parcel's key and data, and who sent it."""
    return f"order {order.key} from {order.sender}: {order.data}"


@task
def confirmed(reply: ReceivedParcel[Json]) -> str:
    """Report the other deployment's answer."""
    return f"confirmed: {reply.data}"


@task
def undelivered(outcome: TimedOut) -> str:
    """Report an order no depot stored in time."""
    del outcome
    return "not delivered in time"


@task
def unanswered(outcome: TimedOut) -> str:
    """Report an order delivered but not answered in time."""
    del outcome
    return "no answer in time"


with Dag(
    "send_order",
    description="Sends an order to acme-eu/prod-eu and waits for the answer.",
):
    sent = Parcel(
        to="acme-eu/prod-eu",
        depot="orders",
        data={"sku": "A-1", "qty": 2},
        key="order-1",
        max_wait=timedelta(seconds=3),
    )
    undelivered(sent.on(TimedOut))
    # Once it was delivered: its replies come to its reply box while the run lives.
    answer = wait_for(sent.replies(), max_wait=timedelta(minutes=5))
    confirmed(answer.on(ReceivedParcel[Json]))
    unanswered(answer.on(TimedOut))

with Dag(
    "take_orders",
    description="Takes each order sent from acme-us, once, and answers it.",
    trigger=orders.parcels("acme-us/*"),
):
    # The Parcel that started the run, read by the type of the parameter it is passed to.
    handled = handle(dag_ctx.event.data)  # pyright: ignore[reportAny]
    Parcel(reply_to=dag_ctx.event.data, data=handled, max_wait=timedelta(seconds=3))  # pyright: ignore[reportAny]
