# Events posted by outside systems

An outside system can post a named event to start a DAG or wake a step already in a run, and
another deployment can send one as a message. In this example a payment starts a run, which
waits for the same order to be packed:

```{literalinclude} ../../examples/docs/named_events.py
:language: python
:caption: examples/docs/named_events.py
```

`EventNamed` selects events: by a name, or by a prefix, and which messages from other
deployments it takes. It isn't an event itself; the event it hands over is a `ReceivedEvent`.
`schedr.EventSelector` is another name for it, for type hints and readers who prefer the
technical term (as `schedr.RunSelector` is for `RunOf`).

## Posting

Post as a signed-in user or with a token, as for triggering a run. For example:

```sh
curl -X POST "$SCHEDR_URL/api/v1/events" -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $SCHEDR_TOKEN" \
  -H 'Idempotency-Key: payment-request-123' \
  -d '{"name":"paid","key":"order-123","data":{"amount":42},"at":"2026-11-08T10:00:00Z"}'
schedr events post packed --key order-123 --data '{"box":"A"}'
```

A name takes ASCII letters, digits, `_`, `-` and `.`, at most 200 bytes. A `.` separates
segments, so a name can't start or end with one or hold `..`; `-` and `_` may stand anywhere
(`orders.paid`, `order-paid`, `orders_v2.paid`). The same rule holds wherever a name appears
(posted, waited for, or sent to another deployment), so any event can travel on a message bus
as it is. A name breaking it is refused with the character or the rule it broke. The key is 1 to 1024 UTF-8 bytes, with no control
characters, line separators or bidirectional marks. Data is JSON, `null` if omitted, and is
limited by `[events] max_size` (1 MiB by default). `at` is when the event happened; it
defaults to the posting time. By default, it may be at most a minute ahead of that time. An
event for a moment before the previous run's gets an empty window (`since` is its own `at`).
The CLI's `--at` supplies it and `--data` also accepts `@file.json`.

Each post creates an event, even if its name and key have been posted before. To retry a
request without creating another event, send the same `Idempotency-Key`: the API returns the
first stored event. Reusing that request key for a different event is rejected. This request
key is separate from the event's key.

## Posting from a task

A task or trigger can post and list events in its own deployment without settings:

```python
from schedr import Dag, Event, EventNamed, ReceivedEvent, api, task, trigger
from schedr.types import Json

@task
def pay() -> None:
    api.post_event("paid", key="order-123", data={"amount": 42},
                   idempotency_key="pay-order-123")
    print(api.events(name="paid", limit=10))

with Dag("payment"):
    pay()

@trigger(wait_for=EventNamed("paid"))
async def audit(event: ReceivedEvent[Json]) -> Event | None:
    await api.apost_event("audited", key=event.key)
    return None

@task
def record(order: str) -> None:
    print("audited", order)

with Dag("audit", trigger=audit()):
    record("order-123")
```

The event records `task:<dag>/<run>/<task>` as `posted_by` (a mapped task includes its
index), or `trigger:<dag>` for a trigger. Use an `idempotency_key=` stable across attempts
when a task may be retried. The agent's own resend after a reconnect is one event anyway.
Secrets the task has read are masked in what it posts, as in its output, and its log says so
(once per process; `schedr task-ctx` says it on stderr each time). Keep secrets out of event
keys: a DAG deduplicates two keys differing only in a secret as one key. `api.ApiError` has
a `.status`: 403 means the route is not open to tasks. A 503 means no answer arrived from
the master within a minute, or the agent stopped before an answer: the call may still have
been made, so send it again with the key it was made with, `error.body["idempotency_key"]`
(yours, or one the agent gave a call without). Tasks can use `GET` and `POST` on
`/api/v1/events`, `POST /api/v1/messages` (see [sending](#sending-to-other-deployments)), and
`POST /api/v1/notifications` for
[notifications](24-notifications.md#sending-from-a-task).

A command task can use the same API:

```sh
schedr task-ctx events post paid --key order-123 --data '{"amount":42}' --idempotency-key pay-order-123
schedr task-ctx events list --name paid
schedr task-ctx api GET '/api/v1/events?name=paid'
```

A Python script run by a command uses `schedr.api` as above. Outside `schedr`, use
`api.Client("https://schedr.example", token="...")`, or set `SCHEDR_SERVER` and
`SCHEDR_TOKEN` and use `api.Client()`. HTTP needs the `schedr[http]` extra. Under `schedr
dags test` (and `run_dag`) a task posts to the test's own local schedr, whose database goes
with it; event triggers stay paused there, so an event starts no other DAG. `Chained` DAGs are
unpaused for operator calls. For a
unit test of one task use [`task_context()`](07-testing.md#one-task-and-its-context).

## Sending to other deployments

A deployment can send an event to other deployments as a **message**: `schedr-postman`
takes it from this deployment's outbox and delivers it to every deployment whose DAGs wait for
its name, this one included (see [Running `schedr-postman`](#running-schedr-postman)). A
message waits in the outbox until a postman takes it.

```python
import schedr
from schedr import Dag, task

@task
def paid(order: str) -> None:
    schedr.send("orders.paid", {"amount": 42}, key=order, idempotency_key=f"paid-{order}")

with Dag("payment"):
    paid("order-123")
```

```sh
schedr messages send orders.paid --key order-123 --data '{"amount":42}'
schedr task-ctx messages send orders.paid --key order-123 --idempotency-key paid-order-123
```

A message is an event: its name, key and data follow the same rules, and the same
`Idempotency-Key` makes a retried send one message. Give it a stable key, such as an order's
ID: a DAG listening for its name starts one run per key, wherever the message arrives.
`schedr.asend` sends from a coroutine. `annotations={"trace.id": ...}` (`--annotation KEY=VALUE`)
adds short texts for the programs carrying the message on a bus, which no receiving deployment is
given ([Annotations](26-parcels.md#annotations)). In `task_context()` what a block sends is kept in
`values.sent_messages`.

A deployment sends only under a name of its own, `[messages] sender` (ASCII letters, digits,
`-` and `_`); without one, a send is refused (`422`) naming the setting. The outbox holds
at most `[messages] outbox_max` messages (100,000): past it a send is refused (`429`) with
how many wait, and nothing queued is dropped. A message no postman takes within
`[messages] outbox_max_age` (7 days) is deleted. The master's
`schedr_outbox_oldest_seconds` says how long the oldest message has waited: 0 while the outbox
is empty, and growing while no postman takes this deployment's messages. Alert on its age, not
on the outbox's size: a busy outbox is big and healthy.

## Receiving messages

An `EventNamed` matches an event by its name (or prefix) and key. An event posted in its own
deployment is taken on that alone. A message from another deployment is taken only when the
`EventNamed`'s `messages=` also takes who sent it:

```python
from schedr import Dag, EventNamed, Messages, dag_ctx

with Dag("ship", trigger=EventNamed("orders.paid")):                    # TRUSTED
    ...
with Dag("audit", trigger=EventNamed(prefix="orders.", messages=Messages.ANYONE)):
    ...
with Dag("bill", trigger=EventNamed("orders.paid", messages=[Messages.OWN, "globex/*"])):
    ...
```

The postman stamps each message it delivers with where it came from. Each kind of event
fills in these fields:

| Event | `local` | `own` | `federation` | `sender` | `verified` |
|---|---|---|---|---|---|
| Posted in this deployment | `True` | `True` | `None` | `None` | `True` |
| A message from this deployment's federation, this deployment included | `False` | `True` | its postman's `[postman] federation` | the sending deployment | `True` |
| A message from another federation, its signature verified | `False` | `False` | that federation | the sending deployment | `True` |
| A message not verified | `False` | `False` | `None` | `None` | `False` |

A federation is the deployments one postman serves, named by its `[postman] federation`; a
sender is a deployment's `[messages] sender`. A message whose signature isn't verified carries no sender:
anyone on a bus could write any name. Its claimed sender is kept only in the receiving
postman's log.

`messages=` takes one of these, or a list of them (any one is enough):

| `messages=` | Takes messages |
|---|---|
| `Messages.TRUSTED` (the default) | with a sender: verified |
| `Messages.ANYONE` | all, unverified ones too |
| `Messages.OWN` | from this deployment's federation (`own`) |
| `"prod-eu"` | from that sender in this deployment's federation |
| `"acme-eu/prod-eu"` | from that sender of that federation, whichever federation it is |
| `"acme-eu/*"` | from every sender of that federation |
| `"*/prod-eu"` | from a sender of that name in any federation |
| `False` or `[]` | none: only events posted here |

So, for each kind of event:

| `messages=` | Posted here | Own federation | Another federation | Unverified |
|---|---|---|---|---|
| `TRUSTED` | yes | yes | yes | no |
| `ANYONE` | yes | yes | yes | yes |
| `OWN` | yes | yes | no | no |
| `"prod-eu"` | yes | from `prod-eu` | no | no |
| `"globex/*"` | yes | no | from `globex` | no |
| `False` | yes | no | no | no |

A sender's name takes ASCII letters, digits, `-` and `_`; `"*/*"` is refused, pointing to
`Messages.TRUSTED`, as is any other form, when the DAG file loads. `True` is refused: it
doesn't say which.

`prefix=` takes every name starting with whole segments: `EventNamed(prefix="orders.")`
matches `orders.paid` and `orders.eu.paid`, never `ordersx`. A prefix ends with `.`, and an
`EventNamed` takes a name or a prefix, not both. A run gets the matched name as
`dag_ctx.event.name`.

The deployment keeps a message only where some DAG takes it, and drops the rest, counted in
`schedr_inbox_dropped{reason}` (`unaccepted`; `refused` for one that isn't a valid event). A
DAG starting to take a sender sees its messages from then on. Of one name from one sender
(every unverified one counting as one sender), it keeps at most `[messages] inbox_per_sender`
(10,000): past it the oldest go (`pushed_out`, a warning at most once a minute), so a flood
from one sender pushes out only its own. Under a prefix a DAG listens to, the same cap holds
for one sender's messages of every name under it together, so a sender inventing names gets no
fresh cap for each. A message is kept for `[messages] inbox_max_age` (7 days) at most, or
`[retention] events` if shorter.

The DAG's page in the UI lists the events it takes from other deployments and from whom, and the
DAG list marks it `messages` (decision 551; [A DAG](../03-guide/12-ui.md#a-dag)).

## Running `schedr-postman`

`schedr-postman` comes in the `schedr` wheel and images beside `schedr`. It keeps no database:
it reads one configuration file, in schedr's format, and carries messages between the
deployments it names. They are its federation.

```toml
[postman]
id = "acme-postman"          # shared by its copies
federation = "acme"          # stamped on every message it delivers
key_file = "/etc/schedr/postman.key"   # signs what it publishes on a bus; needed with one

[[postman.deployments]]
name = "eu"                                  # in its logs and metrics
url = "https://schedr-eu-webserver:8084"     # the deployment's mailbox port
# token_file = "/etc/schedr/eu-postman-token"  # where the port takes a token

[[postman.deployments]]
name = "us"
url = "https://schedr-us-webserver:8084"
```

```sh
schedr-postman --config postman.toml
schedr-postman keys new /etc/schedr/postman.key   # prints the public key for peers to list
```

Over `https://` it presents its certificate from `[tls]` (naming `[tls] postman_name`); in a
mesh or with a token, plain HTTP. `SCHEDR_CONFIG__POSTMAN__*` overrides the file, as for the
other roles, and `[ops]` gives it `/healthz`, `/readyz` and `/metrics`. A key file is an
Ed25519 private key in a PKCS#8 PEM file; one made by `openssl genpkey -algorithm ed25519` works
too. A key file others can read is refused.

Every second it fetches each outbox, works out where each message goes and delivers it:

- **Where a message goes.** To every deployment whose DAGs take its name and sender, by the
  same rules the inbox uses (`messages=`, `prefix=`), the sending deployment included. The
  postman asks each deployment what it listens to (`GET /listening` on the mailbox port).
- **When it leaves the outbox.** Once every one of those deployments took it. Until then it is
  fetched again after its next try, and a deployment that took it already is skipped; its inbox
  would drop the copy anyway, so a message starts one run wherever it arrives, even if the
  postman dies between delivering and acking.
- **A name nobody listens to.** The message is acked at once and gone. It is counted in
  `schedr_postman_unheard{name}`, logged at most once a minute per name, and a message a task
  sent leaves a warning in its run's timeline ("message `orders.paid` had no listener").
- **A deployment that keeps refusing.** After `[postman] refusals_before_out` refused
  deliveries in a row (3; 0 at the first, -1 never) it is left out of destinations, and tried
  again after 10 s, doubling up to 10 minutes; a delivery it takes ends the streak. Its outbox
  is still fetched meanwhile. What is gathered meanwhile never reaches it
  (`schedr_postman_left_out{deployment}` is 1 then).
- **A deployment that can't be reached.** Its messages wait while it can't say what it listens
  to. It is called again after 10 s, doubling up to 10 minutes, and after the same number of
  silences in a row it is left out too, until it answers; any answer ends the streak. With -1
  nothing is lost to it: every message it takes waits in its sender's outbox until it answers,
  so outboxes fill meanwhile.
- **A deployment down.** While the postman can't reach a deployment, its outbox can't be
  fetched, or its last delivery was refused, a warning says so at most once a minute (with -1,
  that its messages are held), and `schedr_postman_down_seconds{deployment}` says for how
  long: alert on it. A refused inbox counts as down until it takes a delivery again.

On Kubernetes the chart runs it as a release of its own, `mode: postman` (see
[Running `schedr-postman` on Kubernetes](../03-guide/10-deployment.md#running-schedr-postman-on-kubernetes)).

Run more than one copy of a postman for availability: copies with the same `[postman] id` split
the deployments by a lease each takes when it fetches (30 s). A copy that finds another holding
a deployment's lease leaves that outbox to it and still delivers there.

**Its view, for the federated postman UI.** A postman serves what it knows of itself, read-only,
on `[postman] view_port` (8085): its id, federation and version, its own key's short
fingerprint, its buses and trusted peers, each deployment with the name it sends under, what it
listens to and when it was last heard, and the last hour's counts. The counts are its copies',
summed from the reports its deployments keep, so whichever copy answers speaks for the whole
postman. Each copy reads them back once a report period (30 s), from the first deployment that
holds its own latest report, those it reaches first; when none does, the counts are the
answering copy's own, and the view says so. The view is as of the copy's last round, and says
when that was: a copy whose rounds stopped shows its age. Until its first round ends it
answers 503. It never shows an address, a token or a key. It is proven as the mailbox port
is: in `[tls] mode = "app"` (the default) the port takes only `schedr ui`'s certificate (naming
`[tls] ui_name`), so the postman needs its own certificate (`[tls] ca`, `cert`, `key`) to serve
it, and refuses to start with a `[postman] view_token_file`; in a mesh it takes the token in
`view_token_file`, the one `schedr ui` presents. Without either, it isn't served, and the
postman runs on.
`schedr ui` draws every postman's view on one map (see
[The federated postman UI](../03-guide/12-ui.md#the-federated-postman-ui)).

## Between federations: Kafka and RabbitMQ

A federation's postman carries messages between its own deployments. To reach another
federation, both postmen use a bus: Kafka, RabbitMQ, both, or neither. Each publishes every
message it fetches on each of its buses, and delivers what it reads there to its own
deployments, by the same rules as above. It never passes a message from one bus to another.

```toml
[postman]
id = "acme-postman"
federation = "acme"
key_file = "/etc/schedr/postman.key"

[[postman.peers]]                     # another federation's postman, trusted by its key
name = "globex"                       # its federation: its keys sign only as globex
keys = ["AVzQdLeO/ueErQ/SrgRjG815yrtHqwGzoCqeamqOtqI="]   # two while one rotates

[[postman.buses]]
name = "main"                         # in its logs and metrics
kind = "kafka"
prefix = "schedr-"                    # the default
[postman.buses.kafka]                 # librdkafka's own properties, as they are
"bootstrap.servers" = "kafka-1:9092,kafka-2:9092"
"security.protocol" = "SASL_SSL"
"sasl.mechanism" = "SCRAM-SHA-512"
"sasl.username" = "schedr"
"sasl.password_file" = "/etc/schedr/kafka-password"   # <property>_file: read at start

[[postman.buses]]
name = "backup"
kind = "rabbitmq"
[postman.buses.rabbitmq]
url = "amqps://schedr@rabbitmq:5671/%2f"              # no password in it
password_file = "/etc/schedr/rabbitmq-password"
```

A secret is never written in the file: a Kafka property naming a password or a secret is
refused, pointing to its `_file` form. schedr sets some Kafka properties itself and refuses
them: `group.id`, `enable.auto.commit`, `enable.auto.offset.store`, `acks` and
`enable.partition.eof`. A postman with a bus needs `key_file`.

- **Where a message goes.** On Kafka, to the topic named by the prefix and the name's first
  segment: `orders.paid` goes to `schedr-orders`. On RabbitMQ, to the exchange `schedr` (a
  topic exchange), with the prefixed name as the routing key: `schedr-orders.paid`. A topic
  whose part after the prefix starts with `.` is reserved for schedr itself; nothing is
  published or read there.
- **What it reads.** The topics, or routing keys, of what its deployments listen to. Its copies
  read together, as Kafka's consumer group `<prefix><federation>.<id>` or RabbitMQ's durable
  queue of the same name. A reader gets what is published from when it joins, not what came
  before. On Kafka a new group starts at the log's end and commits that place at its first
  assignment, so a postman restarted before its first message still reads what came meanwhile.
  Reading never waits for that commit: one that failed (a broker away) is tried again on later
  reads, and a restart before it succeeds starts at the log's end again.
  `"auto.offset.reset" = "earliest"` starts it at the log's start instead, which replays the
  topic. On RabbitMQ the queue exists, bound, once the postman first connects. A publish no
  queue takes is accepted and gone: counted in `schedr_postman_unrouted{bus}`, a warning at
  most once a minute. A binding the postman no longer needs is undone while it runs; one left
  from before a restart stays (AMQP can't list a queue's bindings), its messages dropped as
  nobody's.
- **The signature.** The message's JSON is the payload. Its federation and sender travel as
  headers (`schedr-federation`, `schedr-sender`), with the publishing postman's id
  (`schedr-postman`), `schedr-key-id` (the SHA-256 of the signing public key) and
  `schedr-signature`. The signature is Ed25519 over the federation, the sender, the postman's
  id, the payload and the topic or routing key together.
- **Verified or not.** A message signed by a key of `[[postman.peers]]`, or the postman's own,
  keeps its federation and sender. Anything else is delivered unverified: no signature, an
  unknown key, or a signature that doesn't match (the message changed, or was moved to another
  topic), counted in `schedr_postman_unverified{bus, reason}`. A peer is trusted to speak for
  any federation, this one included: a message it signs naming your own federation is `own`,
  so DAGs taking `Messages.OWN` take it, behind Kafka or RabbitMQ as directly.
- **Its own.** A postman drops what it reads back only when it verifies under its own key and
  names its own id, which its copies share. Another postman sharing its key is verified like
  any peer: two postmen with the same `[postman] federation` and key file, each serving its own
  deployments, exchange messages over a bus as one federation, with no peers to list.
- **When a message leaves the outbox.** Once every bus accepted it, as well as every
  deployment. Kafka is asked for `acks=all`, RabbitMQ for a publisher confirm. A bus down
  holds the message in its outbox, and a bus that took it already isn't given it again.
- **When a read message is done.** Only once every deployment that listens took it. Until then,
  Kafka's offset for that partition isn't committed past it, and RabbitMQ's delivery isn't
  acked. A deployment that is left out no longer holds it. If the postman dies before that,
  the message is read again, and the inbox drops the copy. At most 10,000 messages per bus
  wait like this (`schedr_postman_bus_waiting{bus}`); while that many wait, the bus is read no
  further.

- **What an inbox can't take.** A message larger than a deployment's inbox takes at once
  (`[messages]`'s delivery size), or nesting deeper than 100 levels in its data, isn't delivered
  to that deployment, counted in `schedr_postman_undeliverable{deployment}` with a warning; the
  others still get it. A message read on a topic that isn't its name's is dropped.
- **A bus that fails.** A call on a bus that fails (connecting, publishing, reading, committing)
  ends that bus's work for the round; it isn't called again for 10 s, doubling up to 10
  minutes, while what it should carry waits: in its outbox, or uncommitted on the bus. What its
  driver received meanwhile is still looked at between rounds (in memory, no broker called), and
  anything there ends the wait at once.
- **A Kafka broker that comes back empty.** A broker that lost its data recreates its topics;
  librdkafka ignores a topic recreated that way for as long as its client lives. So a Kafka bus
  makes its clients anew after every broker was away (at most once in 10 minutes), and when it
  read nothing at all for 10 minutes: it joins its group again, and what it had read but not
  committed is read again (deployments drop the repeats). A quiet bus can't tell nothing sent
  from nothing read, so it renews again after 20, 40 minutes, then once an hour, back to 10
  once a message comes; each renewal pauses its group's reading for a few seconds. One topic
  recreated while others still flow isn't noticed: restart the postmen after recreating a topic.

Each bus counts what it published (`schedr_postman_published{bus}`), read
(`schedr_postman_read{bus}`), dropped (`schedr_postman_bus_dropped{bus,why}`: `unreadable`, `unknown_kind` from a newer
postman, an `unverified` Parcel, or `misplaced` on a topic it isn't for), and failed calls
(`schedr_postman_bus_failed{bus}`, a warning at most once a minute).

## Starting a run

`Dag("ship_paid", trigger=EventNamed("paid"))` starts one run per event name and key while
the DAG is live, whichever copy it takes first: posted here or a message, from any sender it
accepts. A name and key already seen by that DAG start no second run. Among copies seen
together, a verified one goes first. The run is planned for the event's `at`, and its tasks
can read `dag_ctx.event.key`, `.data`, `.at`, `.name`, and its origin: `.local`, `.own`,
`.federation`, `.sender` and `.verified`. Events posted while the DAG is paused or absent are
not caught up; a held DAG waits until the hold clears. Queued event runs count against
`[triggers] max_queued_events`.

## Waiting in a run

`wait_for(EventNamed("packed", key=...))` is a step the master ends without a worker or
slot. It takes the first matching event posted since the run was created, including one
posted while the run was queued or before the step began waiting. Every run waiting for a
matching event can receive it. Without `key=`, any key matches.

The key may be a literal string, a run parameter, `dag_ctx.run.id`, `dag_ctx.dag_id`,
`dag_ctx.event.key`, or an upstream task's output. A reference must resolve to a valid event
key; a missing or invalid value fails the step. The event is a `ReceivedEvent[Json]`, read
through `.on(ReceivedEvent[Json])` as above: its `key`, `data` and `at`, and its origin
(`name`, `local`, `own`, `federation`, `sender`, `verified`), which a DAG can pass on by field
(`waited.sender`). It is a class of its own, not an `Event`: what schedr hands over is a
`ReceivedEvent`, what your code makes (a trigger function's result, a task's output) an
`Event`, so nothing your code holds can drop or make up an origin. A task taking a wait's
value annotates it `ReceivedEvent[Json]`; one taking either kind, `Event[Json] |
ReceivedEvent[Json]`; `.event` gives a received one's plain `Event`, without its origin. If no
matching event is posted
within `max_wait`, the step ends with `TimedOut`; without `max_wait`, the master's
`[sensors] default_max_wait` applies.

## Reading an event in a sensor

A sensor can inspect a matching event before deciding whether to finish. Define it inside
`with Dag(...)` when its key depends on the run: `dag_ctx` and the run's parameters are
references there, as are upstream outputs.

```{literalinclude} ../../examples/docs/named_event_sensor.py
:language: python
:caption: examples/docs/named_event_sensor.py
```

The master gives the first matching event posted since the run was created and no later than
its `max_wait` to the function's first parameter, annotated `ReceivedEvent[...]`. `NOT_YET` means “not this event”: it waits
for a later match until `max_wait`. A retry gets the same event. An event whose time was
taken before the one it said `NOT_YET` to but stored after it is still given, if it is no more
than a minute older (`SCHEDR_HIDDEN__MASTER__EVENT_LOOKBACK`); none is given twice. Without
`key=`, any key matches. As with the node, every waiting run can receive the same event.

## Deciding whether an event starts a run

A trigger can inspect each posted event before starting a run:

```{literalinclude} ../../examples/docs/named_event_trigger.py
:language: python
:caption: examples/docs/named_event_trigger.py
```

`@trigger(wait_for=EventNamed("paid"))` takes no `key=`: it is called for each event of
that name posted while the DAG is live, with the `ReceivedEvent` as its first parameter.
Each event is passed once. The returned `Event` starts a run, with the input event's key and `at` unless
the return gives its own; `None` starts none. A repeated key still starts no second run. A trigger function returns a
plain `Event`: what it returns is this deployment's own, whatever it was called for (`return
event.event` starts a run with the event it was given, without its origin).
A failed call is retried with the same event, subject to `run_retries=` and the trigger's
[other call rules](21-wait-for.md#deciding-per-run-triggerwait_for).
