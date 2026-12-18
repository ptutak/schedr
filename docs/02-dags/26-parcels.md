# Parcels between deployments

A Parcel is data a DAG sends to one depot of one other deployment, and is told what became of
it. Events and messages are sent and forgotten, like UDP datagrams: a message nobody takes is
gone. Parcels are confirmed and resent, like TCP: while its sender keeps it, a Parcel is either
stored by the depot it was sent to, once, or its sender is told it wasn't. How they travel, and
what each side keeps, is in [Parcels between deployments](../03-guide/25-parcels.md).

In this example one deployment sends an order and waits for the answer; the other takes each
order once, handles it and answers:

```{literalinclude} ../../examples/docs/parcels.py
:language: python
:caption: examples/docs/parcels.py
```

A deployment sends Parcels only with a sender name, `[messages] sender`, and a postman
(`schedr-postman`) carrying them, as [messages](22-events.md) need. Without a sender name a send
is refused, saying which key to set; Parcels sent to it are still received.

## Sending

`Parcel(...)` is a node the master sends and holds, without a worker or a slot:

```python
sent = Parcel(to="acme-eu/prod-eu", depot="orders", data=order, key="order-1")
```

| Argument | What it is |
|---|---|
| `to` | The deployment: `"federation/sender"`, a `Contact`, or a reference to an address upstream (a received Parcel's `sender`). No wildcards: a Parcel goes to one deployment. |
| `depot` | The depot there: ASCII letters, digits, `-`, `.` and `_`, as an event's name. |
| `data` | JSON, or a reference to an upstream output; at most `[events] max_size` (1 MiB) and 100 levels deep. |
| `key` | Your own key: a string or a reference. Readers can select by it. |
| `in_reply_to` | A Parcel ID this one refers to. |
| `annotations` | Texts by name for the programs carrying it on a bus ([Annotations](#annotations)). |
| `wait_for` | `Delivered` (the default) or `Read`: the receipt it waits for. |
| `max_wait` | How long it waits; `[sensors] default_max_wait` if not given. |
| `reply_to` | For a reply: the received Parcel it answers, upstream. Not with `to` or `depot`. |

It ends on its receipt, its outcome routed with `.on(...)`:

| Outcome | When |
|---|---|
| `Delivered` | A depot stored it (`wait_for=Delivered`). |
| `Read` | Its depot's read rule was met (`wait_for=Read`). |
| `PartlyRead` | `wait_for=Read`: some DAGs read it, and the rest of the copies expired or were refused, so it will never be `Read`. |
| `Refused` | `wait_for=Read`: a run there [refused it](#refusing-a-parcel) and none read it; its `reason` says why. Grey, the run successful: an answer, not a failure. |
| `TimedOut` | No such receipt within `max_wait`. Grey, the run successful, as any wait's. |

Until its receipt comes, the Parcel is sent again with the same ID, at growing intervals (10 s,
doubling up to 5 min); after `delivered`, while it waits for `read`, only a small probe is sent.
Repeats stop at the receipt or at `max_wait`'s end. A Parcel a broker missed (Kafka or RabbitMQ
down as it was sent) keeps going out whole, and is published again, until every bus of its
postman took it, however soon a deployment here had it. The receiving deployment drops a repeat it
already has and answers with the Parcel's current state, so a lost receipt costs one more round.

`to=Contact("billing")` names an address by a name of your deployment's own, so a DAG sends
alike in each environment:

```toml
[parcels.contacts]
billing = "acme-eu/prod-eu"
```

A contact the configuration doesn't name is an error on the DAG when the master checks its
parse.

### From task code

A task sends with `schedr.parcel(to, depot, data, key=...)` (or `await schedr.aparcel(...)`),
and answers a Parcel it was handed with `parcel.reply(data)`. Both return the Parcel's ID once
it is in the outbox, and wait for nothing; the Parcel is repeated until its receipt as a node's
is. A retried task sends the same Parcels under the same IDs, so the receiving deployment
stores each once. A Parcel's ID comes from the task and its `key=` when it has one, else from
its content (where it goes, its data and its annotations) and which identical send of the attempt it is, so a
retry may refuse, skip or reorder sends and still match. A Parcel is one Parcel however often it
is sent only with a key, or with content a retry rebuilds the same:

```python
# The same Parcel on every retry: its key names it.
schedr.parcel("acme-eu/billing", "orders", order, key=f"order-{order['id']}")
# A new Parcel on every retry: the content holds something made afresh.
schedr.parcel("acme-eu/billing", "orders", {"id": str(uuid.uuid4()), **order})
```

The same key with other content is refused (`409`), never sent twice. Two identical sends
without a key are two Parcels, told apart by their order: sent at the same time (threads, tasks
of one attempt), they have none, and a retry sending fewer of them may send one again under
another ID. Give such sends a key. A task's `reply_to` answers the Parcel its own run holds, else
one its DAG holds, else any this deployment received.

A script sends with `schedr-ctx parcels send --to acme-eu/prod-eu --depot orders --data
'{"sku":"A-1"}'` (or `--reply-to <id>` for a reply), which prints the Parcel's ID. A person, or
a system outside schedr, sends with `schedr parcels send` (the same options, through
`POST /api/v1/parcels`) and follows one with `schedr parcels show <id>`.

### Annotations

A Parcel, a reply or a message may carry **annotations**: short texts by name, for the programs
that carry it between federations (a bridge, a proxy, a monitor reading the bus), as headers are
for an HTTP proxy.

```python
Parcel(to="acme-eu/prod-eu", depot="orders", data=order, annotations={"trace.id": trace})
schedr.parcel("acme-eu/prod-eu", "orders", order, annotations={"priority": "high"})
parcel.reply({"ok": True}, annotations={"trace.id": trace})
```

From a command line: `--annotation trace.id=ab12`, repeated for more. In a node, a value is a
string or a reference to one.

- At most 32, each named as an event is (ASCII letters, digits, `-`, `_` and `.` between
  non-empty parts, at most 200 characters), each value at most 1,024 bytes.
- They travel in the signed JSON, so a program on the bus can read them and can't change them
  unnoticed. Don't put a secret there.
- **The receiving deployment never sees them:** its postman checks the signature with them and
  delivers without them. What the receiving DAG needs goes in `data`.
- They are part of what a Parcel is: the same key with other annotations is refused, as with
  other data.

An annotated Parcel needs the postmen on both sides on 1.6.0 or later: an older one can't read
it, and its sender times out. Upgrade the postmen before you use annotations.

## Receiving: depots and readers

A deployment has one depot of a name: a sender addresses it by that name. `Depot` gives it its
read rule; declaring it once and importing it in every DAG that reads it is easiest:

```python
# orders.py, imported by the DAGs reading it
orders = Depot("orders")                          # read=ReadBy.ALL
audit = Depot("audit", read=ReadBy.AT_LEAST_ONE)
```

Another `Depot` of the same name, in another file or root, is the same depot: it must read it
the same way. One with another read rule in the same parse (one root's files) is an error naming
each rule and where it is declared. Parses of other roots aren't checked against each other:
where the DAGs reading a depot disagree, it is read `ALL` (the rule that never says `read` too
soon), the master warns (in its log and in the Deployments page's Status block), and the
Depots table marks each reader's rule.
A depot exists in a deployment once a DAG parsed there reads it; it stores only Parcels from
senders some reader of it accepts, a copy for each DAG reading it. A DAG that starts reading it
later gets none of what was stored before.

A DAG reads a depot through one reader, `orders.parcels(...)`, which says what it takes:

```python
orders.parcels("acme-us/*")                       # the oldest one from any acme-us sender
orders.parcels(["acme-us/prod-us", "*/billing"], key="order-1")
orders.parcels("*/*", all=True, most=100)         # every unread match, at most 100, as a list
```

The senders come first, in the forms of `messages=`: `acme-us/prod-us`, `acme-us/*`,
`*/prod-us`, `*/*`, or a list of them. `key` and `in_reply_to` narrow it; `settled_by` names
the step that settles what it takes (below). A second reader of the same depot in one DAG is
an error naming both.

The reader is used in one of four ways:

| Use | What happens |
|---|---|
| `Dag(trigger=orders.parcels(...))` | One run per Parcel, taken as the run is created; the run reads it as `dag_ctx.event.data`, a `ReceivedParcel`. Filtering or shaping is the run's own first step. |
| `wait_for(orders.parcels(...))` | A step the master ends when its reader takes a Parcel, when the step's turn comes; no worker and no slot. Its value is the Parcel (a list with `all=True`), else `TimedOut` after `max_wait`. |
| `@sensor(wait_for=orders.parcels(...))` | The sensor's function is handed the Parcel as its first parameter. Returning `NOT_YET` gives that Parcel back unread, and a later one is handed next. |
| `@task(parcels=orders.parcels(...))` | The task starts once its reader takes something, the Parcels handed to its first parameter; none within its `max_wait` and the step fails, saying so. A task taking Parcels can't be mapped yet: take them with `all=True` and loop. |

A DAG started by a depot's reader starts one run per Parcel, and a DAG runs one run at a time
unless it says otherwise (`max_active_runs`, 1 by default): the rest wait. For Parcels its runs
can handle side by side, give it `max_active_runs=None` (or a number); in the Stress suite, 800
Parcels of one-second runs took 17 minutes one at a time and 83 seconds side by side. To handle
Parcels in batches instead, start the DAG another way (a schedule) and take them in one step
with `all=True`.

A script's operator takes them with `ScriptOperator(..., parcels=orders.parcels(...))` and
reads them with `schedr-ctx parcels list`, one line of JSON.

A `ReceivedParcel` has its `id`, `sender` (`federation/sender`, an address to answer), `depot`
(`None` for a reply), `key`, `in_reply_to`, `data` and `received_at`.

### Held until the run settles it

A copy a reader takes is held for its run: no other reader gets it, it doesn't age out, and a
retry of the step gets the same one. When the run settles it, the copy is read, and the sender
gets a `read` receipt naming the DAG. When the run fails or is cancelled first, the copy goes
back unread for that DAG, for its next run to take.

Copies are settled only once their run has ended. Without `settled_by=`, they are read if the
run succeeded. With it, the reader names a step: the copies are read if that step succeeded,
even when the run then failed. Either way the sender hears `read` as the run ends; a DAG that
wants it sooner reads in a short run and starts the rest as another run. The step is made
first, to have its handle, and must come after the reader's use in the graph:

```python
with Dag("intake"):
    done = finish()
    order = wait_for(orders.parcels("acme-us/*", settled_by=done))
    order >> done
```

A copy returned unread `[parcels] max_returns` times (3) is dropped, its sender told `expired`,
so a Parcel that always fails its run can't start runs forever.

### Refusing a Parcel

A run that can read a Parcel but won't take it says so, instead of failing until it expires:

```python
@task
def check(order: ReceivedParcel) -> None:
    if order.data["customer"] not in known_customers():
        order.refuse("no such customer")
```

The DAG's copy is then done: never read, returned or tried again, whatever the run ends with and
whatever its `settled_by` step does. It is applied as the run ends, and the sender hears
`refused` with the reason. The task goes on after `refuse`; end it, or the run, as you like.

- The reason is printable, 200 characters at most. Refused twice, the first reason stays.
- Any task of the run holding the Parcel may refuse it; a Parcel the run doesn't hold is an error.
- A sensor that refuses its Parcel and returns `NOT_YET` gives nothing back: the copy is refused,
  and a later Parcel is handed next.
- From a coroutine, `await order.arefuse(...)`; from a script, `schedr-ctx parcels refuse <id>
  --reason "no such customer"` (with `--sender` if the run holds two senders' Parcels of one ID).
  In `task_context()` the refusals are kept in `refused_parcels`.

The sending DAG branches on it:

```python
sent = Parcel(to="acme-eu/prod-eu", depot="orders", data=order, wait_for=Read)
tell_sales(sent.on(Refused))      # its parameter: Refused, with id and reason
```

A plain `sent >> next_step()` runs once the Parcel was read, as after any wait: not when it was
refused or ran out of time.

### When a Parcel counts as read

A depot's read rule says when its sender is told `read`:

| Rule | The sender is told |
|---|---|
| `ReadBy.ALL` (the default) | `partly_read` once some DAGs read their copies, `read` once every one has. If the rest expire or are refused, `partly_read_final`: it will never be `read`. |
| `ReadBy.AT_LEAST_ONE` | `read` at the first DAG reading its copy. |

Only DAGs not paused count; a copy already read or refused always does. `expired` comes only when
no copy was read and every one aged out or was returned `max_returns` times; `refused` when no copy
was read, none is open and at least one was refused. So with several DAGs reading a depot, one
refusing is not the answer while another may still read it.

### How much a depot keeps

A depot keeps at most `[parcels] depot_per_sender` (10,000) copies of one sender per DAG, unread
or held. Past it, that DAG's new copies wait, and become readable as its open copies drop below
the cap, so a slow DAG fills only its own share. The depot refuses a Parcel only when every DAG
reading it is full; its sender gets a `full` hint and sends it again with its next repeat.
Nothing stored is pushed out. A copy unread for `[messages] inbox_max_age` (7 days) expires.

## Replies

A Parcel sent has a reply box, open while the sending run lives. A reply is itself a Parcel,
with its receipts, that can be answered in turn.

```python
sent = Parcel(to="acme-eu/prod-eu", depot="orders", data=order)
answer = wait_for(sent.replies(), max_wait=timedelta(minutes=5))
```

`sent.replies(key=..., all=..., most=..., settled_by=...)` reads the box as a depot's reader
reads a depot: in `wait_for(...)` or a task's `parcels=`, its copies held and settled the same
way. It comes after the Parcel by itself, once the Parcel was delivered (or read): a Parcel
that timed out has no one to answer it.

Answer in the DAG with a node, `Parcel(reply_to=answer, data=...)`, `answer` a received Parcel
upstream; or from task code with `parcel.reply(data)`. When the sending run ends, its box
closes: replies unread then expire, and later ones get a `not here` hint.

## What you see

- **The DAG's page** lists the depots it reads, with their senders and key, and its `Parcel`
  nodes' reply boxes; a DAG started by Parcels has the trigger kind `Parcels` (decision 551).
- **The run's page** lists the Parcels its run sent, each with its receipts as they came and the
  hints (`not here`, `full`, `too_far`, `too_late`) the receiving side gave.
- **The Deployments page** lists the depots with their read rule and, per DAG reading each, its
  waiting, unread and held copies, and the run holding each held one; readers declaring
  different rules are marked.
- `schedr parcels show <id>` prints a Parcel's state and its receipts.

## Settings

| Key | Default | What it does |
|---|---|---|
| `[messages] sender` | none | This deployment's sender name; without it nothing is sent. |
| `[parcels] contacts` | none | Addresses by name: `billing = "acme-eu/prod-eu"`. |
| `[parcels] max_returns` | 3 | How often a copy comes back unread before it is dropped. |
| `[parcels] depot_per_sender` | 10,000 | The most copies of one sender a DAG holds, unread or held. |
| `[parcels] outbox_max` | 100,000 | The most Parcels repeating at once; past it a send is refused (`429`), nothing dropped. |
| `[parcels] longest_wait` | 7 days | The furthest a received Parcel's deadline may lie ahead; later, it is answered `too_far` and not stored. |
