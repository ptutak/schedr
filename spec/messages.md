# messages

## sending

- `messages/sending/route` [built] (D543, DN59, DN69): A message is an event sent under its name: `POST /api/v1/messages` (name, key, data, `at`), the same for people (`schedr messages send`), tasks (`schedr.send(name, data, key=)`, `schedr-ctx messages send`) and API users with the rights posting an event takes.
- `messages/sending/sender-name` [built] (DN57, DN69): A deployment names itself as a sender in its own config, `[messages] sender` (letters, digits, `-`, `_`); unset, it sends nothing (a send refused naming the key) and still receives. Deployments may share a name.
- `messages/sending/outbox` [built] (D543, DN66, DN67): A sent message waits in its deployment's outbox (its database) until the postman acks it: at most `[messages] outbox_max` rows (100,000; past it a send is refused with 429, nothing dropped) and `outbox_max_age` (7 days). Each row has a next try (10 s doubling to 5 min, hidden), so a destination down slows only its own messages.
- `messages/sending/mailbox-port` [built] (D543, DN58, DN66): The webserver (and standalone) serves the outbox and inbox to the postman on a port of its own, built as the UI's port: mTLS with the role name `[tls] postman_name` (`schedr-postman` by default) in app mode, a token in mesh mode or standalone; `GET /outbox`, `POST /outbox/ack`, `POST /inbox`.

## postman

- `messages/postman/binary` [decided M5.4d] (D543, DN78): The postman is a separate binary, `schedr-postman`; the buses' client libraries (rdkafka, lapin) live only there, never in `schedr`.
- `messages/postman/stateless` [decided M5.4d] (DN58, DN66): The postman keeps no database: its config is the deployments (addresses, credentials), the buses, its key pair and trusted peers; what it has delivered lives in each sending deployment's outbox. Copies of one postman share its id and split the source deployments by a lease each, for the work only.
- `messages/postman/acks` [decided M5.4d] (DN66, DN68): The postman computes each batch's destinations at gather (every deployment whose DAGs accept the name, the sender's own included, and each bus) and acks a message once every one of them took it; one not taken stays and is fetched again. A message with no destination is acked at once, counted by name and shown in the sending run's timeline.
- `messages/postman/left-out` [decided M5.4d] (DN70): A deployment refusing `[postman] refusals_before_out` deliveries in a row (3; 0 at once, -1 never) is left out of destinations and retried with a backoff (10 s to 10 min, hidden); what is gathered meanwhile never reaches it. Kept in memory only.
- `messages/postman/seen-cache` [decided M5.4d] (DN63): The receiving postman remembers the envelope IDs it handed to inboxes (100,000 or 10 minutes, hidden) and drops repeats before calling the inbox; it only saves work.
- `messages/postman/stamps` [decided M5.4d] (DN75): The postman stamps every message it delivers with its federation and sender, and `own` when that federation is its own; an unverified message gets none, its claimed sender kept only in the postman's log and metrics with the reason.

## bus

- `messages/bus/drivers` [decided M5.4e] (D543, DN58): Two bus drivers, Kafka (rdkafka) and RabbitMQ (lapin), either, both or none: the postman publishes its federation's messages on each configured bus and delivers what it reads from any to its inboxes, never relaying between buses.
- `messages/bus/topics` [decided M5.4e] (DN59, DN73): A message's Kafka topic is the bus prefix (`schedr-`) and its name's first dot segment (`orders.paid` on `schedr-orders`); on RabbitMQ the prefixed name is the routing key on one exchange. Topics whose part after the prefix starts with `.` are reserved for schedr's system channels, never an event's.
- `messages/bus/signatures` [decided M5.4e] (D543, DN57, DN58, DN75): Each postman signs what it publishes (Ed25519); a message signed by a trusted peer's key keeps its federation and sender, anything else is delivered unverified. Peers list one or more keys, for rotation.

## receiving

- `messages/receiving/listening` [built] (D543, DN54, DN72): A deployment listens to the names and prefixes its DAGs' `EventNamed`s wait for, paused DAGs included, computed when each DAG is parsed (`event_listeners`) and logged as they change; a DAG with `messages=False` adds nothing.
- `messages/receiving/forms` [built] (DN57, DN72, DN74, DN75): `EventNamed(name or prefix=, key=, messages=)`: `messages=` is `Messages.TRUSTED` (default), `ANYONE`, `OWN`, sender forms (`prod-eu`, `acme-eu/prod-eu`, `acme-eu/*`, `*/prod-eu`), a list, or `False`/`[]`. A prefix is whole segments ending with `.`. An event posted here is always taken by name or prefix and key; `messages=` filters only messages. `EventSelector` is the same class.
- `messages/receiving/inbox` [built] (D543, DN54, DN58, DN76): The inbox stores a message only where some DAG takes it, deduplicated by envelope ID, capped per name and sender and per listened prefix and sender (`[messages] inbox_per_sender`, 10,000, oldest pushed out; every unverified sender counted as one) and by age (`inbox_max_age`, 7 days); drops counted by reason in `schedr_inbox_dropped`.
- `messages/receiving/dedup` [built] (D543, DN57, DN75): Copies are dropped by layer: the inbox by envelope ID (a postman's repeats), the store once per name, federation, sender and key; only a DAG's trigger counts the key alone, over the copies it accepts.
- `messages/receiving/one-run` [built] (D354, DN57, DN65): An `EventNamed` trigger starts at most one run per event name and key over the copies it accepts; among copies read together a verified one first, never waiting for one. An `@trigger(wait_for=EventNamed(...))` function is called once per stored copy it accepts.
- `messages/receiving/name-order` [built] (DN60, DN77): Event names compare as bytes in the database (Postgres `COLLATE "C"` on the name columns; SQLite natively), so a prefix's range is exact under any locale.

## origin

- `messages/origin/stamp` [built] (DN57, DN65, DN75): Every stored event says where it came from: posted here (`local`, `own`, no federation or sender), a message of the delivering postman's own federation (`federation`, `sender`, `own`), of another (`federation`, `sender`), or unverified (none of them). The inbox takes a delivery's stamp as given and refuses half of one; `verified` is local or with a sender.
- `messages/origin/received-event` [built] (DN74, DN75, DN77): What schedr hands over (a wait's value, what a waiting sensor or trigger function gets) is a `ReceivedEvent`: key, data, at, name and the whole stamp, no field defaulted, a stamp no delivery gives refused; what code makes is an `Event`, a class apart (`.event` gives it). `dag_ctx.event` gives a run's event's fields, the stamp included.
