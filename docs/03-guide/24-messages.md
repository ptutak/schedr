# Messages between deployments

This page explains how a message travels from one deployment to another, what each part keeps,
what is guaranteed, and what you see when something fails. How to send and receive messages in
a DAG is in [Events](../02-dags/22-events.md); running the postman on Kubernetes is in
[Deployment](10-deployment.md#running-schedr-postman-on-kubernetes).

## The parts

| Part | What it is | What it keeps |
|---|---|---|
| **The outbox** | A table in the sending deployment's database. | Every message sent and not yet acknowledged. |
| **The mailbox port** | A port of the deployment's webserver (or standalone), for the postman alone. | Nothing of its own: it serves the outbox, the inbox and what the deployment listens to. |
| **`schedr-postman`** | A separate binary, one release per federation, in one or more copies. | Nothing on disk: its config, its key pair and what it has seen in the last minutes, in memory. |
| **A bus** | Kafka or RabbitMQ, between federations, optional. | Messages, for as long as the bus keeps them. |
| **The inbox** | A table in the receiving deployment's database. | Messages some DAG there takes, for 7 days. |

A **federation** is the set of deployments one postman serves. Inside it, the postman carries
messages itself. Between federations, each postman publishes on its buses and reads from them.

**Try it.** On your machine, `make standalone-separate-ui` runs one federation with a postman and
its federated UI on 8084. `make demo-kind-postman` runs three federations on a local kind
cluster: standalones s1 and s2 (federation acme) and s3 (globex) each send `demo.order` every
minute over Kafka to s4 (initech), which takes them and verifies their signatures. Their UI is
on 8082 and the federated postman UI on 8083; `BUS=rabbitmq make demo-kind-postman` runs it over
RabbitMQ instead. `make demo-kind-postman-down` removes it. `make chaos-kind` sends a burst of
events and one of Parcels between them over each bus in turn, while it kills pods and the broker
and cuts a postman off, and checks each arrived once and started one run (`BUSES=rabbitmq` for
one bus).

## A message's way

```text
task: schedr.send("orders.paid", ...)
  -> outbox (deployment eu)
  -> postman acme fetches it          GET /outbox on eu's mailbox port
  -> to each deployment listening      POST /inbox on their mailbox ports
     and to each bus                   Kafka topic schedr-orders, or RabbitMQ
  -> acknowledged on eu                POST /outbox/ack, once all of them took it
                                       ... on a bus ...
  -> postman globex reads it, checks its signature, delivers to its deployments
  -> inbox -> the EventNamed trigger starts a run
```

1. **Sending.** A task (`schedr.send`), a person (`schedr messages send`) or an API user posts a
   message: a name, a key, data and a time. It is an ordinary event sent under its name. The
   deployment must name itself as a sender (`[messages] sender`); unset, a send is refused,
   saying which key to set. The message waits in the outbox: at most `[messages] outbox_max`
   rows (past it a send is refused with 429, nothing dropped) and `outbox_max_age`.
2. **Fetching.** The postman works in rounds, each fetching every deployment's outbox: a round
   that delivered or acknowledged anything (a bus's message committed there included) is
   followed at once, so a burst moves at the speed of its batches; after one that moved nothing
   it waits a second at most, and a message a bus received starts the next round within about
   50 ms. A fetch takes that
   deployment's lease for the postman's id (30 s). Another copy of the same postman finding it
   held serves other deployments, so copies split the work.
3. **Where it goes.** The postman asks each deployment what it listens to (`GET /listening`):
   the names and prefixes its DAGs' `EventNamed`s wait for, with their `messages=`. A message
   goes to every deployment that takes its name and sender, the sender's own included, and to
   every bus.
4. **Acknowledging.** Once every destination took it, the postman acknowledges it and the
   outbox forgets it. One that some destination didn't take stays, and is fetched again after
   its next try. A message nobody listens to is acknowledged at once and counted, and a task
   that sent it gets a warning in its run's timeline.
5. **Receiving.** The inbox stores a message only where a DAG takes it, and drops a copy it has
   seen. The message becomes an ordinary event of that deployment: an `EventNamed` trigger
   starts a run, a waiting step goes on.

## Between federations

Each postman publishes its federation's messages on each of its buses, and delivers what it
reads from any of them to its own deployments. It never relays from one bus to another.

- **Topics.** On Kafka a message's topic is the bus prefix and its name's first segment:
  `orders.paid` goes to `schedr-orders`. On RabbitMQ the prefixed name is the routing key on one
  exchange, and each postman has a durable queue bound to the names its deployments listen to.
- **Signatures.** Each postman has an Ed25519 key pair and signs what it publishes. A postman
  lists the peers it trusts, each by its federation's name and public keys. A message signed by
  a trusted peer as its own federation keeps its federation and sender; its key signing as any
  other federation (or as the postman's own) is refused, logged naming the peer. One unsigned,
  badly signed, signed by a key no peer lists or signed as another federation is still
  delivered, **unverified**, and a DAG takes it only with `messages=ANYONE`. The peer entry is
  what ties a key to a federation, as a certificate would; whoever holds a federation's private
  key speaks for it, so a stolen key is taken out of every peer's list.
- **Its own messages.** A postman drops what it reads back that it published itself (signed
  with its own key and naming its own id).
- **Commits.** A postman commits a Kafka offset, or acknowledges a RabbitMQ delivery, only once
  every deployment of its own that listens took the message. A message leaves its outbox only
  once every bus accepted it. A Kafka commit waits for the broker's answer on a thread of the
  bus's own: a broker that stops answering delays commits, never reading nor the postman's
  stop.
- **Joining.** A postman reads what is published from when it joins. A new Kafka group starts at
  the log's end; a RabbitMQ message no queue takes is counted (`schedr_postman_unrouted`) and
  warned about.

## What is guaranteed

- **At least once.** A message is acknowledged only after every destination took it, so a
  postman that dies between delivering and acknowledging delivers again. Copies are expected.
- **One run per key.** Copies are dropped in layers: the postman remembers the envelope IDs it
  delivered (10 minutes), the inbox drops a repeated envelope ID, and an `EventNamed` trigger
  starts at most one run per name and key over the copies it accepts. A task sending a message
  should give it a stable key, so its retries start one run.
- **No order.** Messages may arrive in any order.
- **No trust between deployments.** Anyone sending a name reaches its listeners. The inbox
  bears the spam: per name and sender it keeps at most `[messages] inbox_per_sender` (every
  unverified sender counted as one), for `inbox_max_age`.
- **Where it came from.** Every stored event says so: posted here, from the postman's own
  federation, from another federation (verified by signature), or unverified. A DAG chooses
  what it takes with `messages=` (`TRUSTED` by default: never an unverified one).

## When something fails

| Situation | What happens | What you see |
|---|---|---|
| A deployment refuses deliveries | After `[postman] refusals_before_out` refusals in a row (3) it is left out of destinations, and tried again after 10 s, doubling up to 10 minutes. What is gathered meanwhile never reaches it; its outbox is still fetched. | A warning in the postman's log; `schedr_postman_left_out` is 1 |
| A deployment can't be reached | Its messages wait while it can't say what it listens to; it is called again with the same backoff, and left out after the same number of silences. With `refusals_before_out = -1` it is never left out, and its senders' outboxes fill instead. | A warning once a minute; `schedr_postman_down_seconds` (alert on it) |
| The postman is down | Messages wait in the outboxes, up to `outbox_max` and `outbox_max_age`. Nothing is lost while it restarts. | The outbox's oldest message's age, a gauge and a warning on the Deployments page past an hour |
| A bus is down | Messages for other federations wait in the outboxes: one leaves only once every bus accepted it. | The postman's log |
| A postman copy dies | Another copy takes the deployments it held once their leases run out (30 s). | Nothing to do |
| A peer's key changes | Its messages arrive unverified until this postman lists the new key; a peer may list several keys while rotating. | The unverified counts, on the Deployments page and the federated postman UI |

## What you see

- **The Deployments page** draws each postman from what its deployments record: its id, its
  buses as thick lines, a wire to each deployment it serves, federations trusting each other
  both ways inside one outline, its trusted peers and its last hour's counts (see [Postmen and buses](12-ui.md#postmen-and-buses)).
- **The federated postman UI** is a `schedr ui` listing postmen instead of deployments. It asks
  each postman for its view and draws every federation and the buses between them on one map,
  federations trusting each other both ways inside one outline, with what is wrong listed
  above it (see
  [The federated postman UI](12-ui.md#the-federated-postman-ui)).
- **Metrics.** The postman's `schedr_postman_*` on its ops port: messages delivered, published
  on a bus and read from one; deliveries refused and fetches failed; deployments left out
  (`left_out`) or down (`down_seconds`); messages nobody listens to (`unheard`), and unverified
  and unrouted ones. A deployment's `schedr_inbox_dropped` counts what its inbox dropped, by
  reason.

## Settings

| Setting | Default | What it does |
|---|---|---|
| `[messages] sender` | none | The name this deployment sends under; unset, it sends nothing |
| `[messages] outbox_max` | 100,000 | The most messages waiting in the outbox; past it a send is refused |
| `[messages] outbox_max_age` | 7 days | How long a message waits before it is dropped |
| `[messages] inbox_per_sender` | 10,000 | The most messages kept per name and sender |
| `[messages] inbox_max_age` | 7 days | How long the inbox keeps a message |
| `[postman] refusals_before_out` | 3 | Refusals or silences in a row before a deployment is left out (0 at once, -1 never) |
| `[postman] view_port` | 8085 | The postman's view, for the federated postman UI |

The postman's other settings (its deployments, peers, buses and key) are in
[Running `schedr-postman`](../02-dags/22-events.md#running-schedr-postman).
