# parcels

## guarantee

- `parcels/guarantee/no-silent-loss` [decided M5.5c] (D549): Events are sent and forgotten, as UDP datagrams; Parcels are confirmed and resent, as TCP. While its sender keeps a Parcel (the node's `max_wait`, or `[messages] outbox_max_age` for a send from code), it is either stored by the addressed depot once, its sender told `delivered`, or its sender is told it wasn't (`TimedOut`, `expired`): never lost without its sender knowing. Each depot stores it once; a run processes it at least once (`parcels/depots/held`). Provided a trusted path between the two federations exists within that time and both databases keep their data.

## addressing

- `parcels/addressing/parcel` [decided M5.5c] (D549, DN101): A Parcel is addressed data sent to one depot of one deployment, never broadcast: not a message nor an event, though it travels through the outbox, the postmen and the buses as messages do; it carries an ID, `to`, `depot`, `data`, an optional `key` (the author's own), an optional `in_reply_to`, and its sender's deadline (the time it stops repeating it, `parcels/routing/resend`), signed with the rest.
- `parcels/addressing/to` [decided M5.5d] (D549): `to=` names one deployment as `federation/sender`: written out, a contact (`to=Contact("billing")`, from `[parcels.contacts]`; one missing is an error at parse, naming the key) or a value from upstream (a received Parcel's `sender`); no wildcards.
- `parcels/addressing/depot` [decided M5.5d] (D549): `depot=` names one depot of the addressed deployment, concrete (no wildcards); a depot name is ASCII letters, digits, `-`, `.` and `_`, as an event name.
- `parcels/addressing/sender` [decided M5.5c] (D549): A Parcel's sender is its deployment's `[messages] sender` and its postman's federation, stamped by the postman; a DAG never states it. A deployment without a sender name sends no Parcels (refused, naming the key) and still receives them.
- `parcels/addressing/verified-only` [decided M5.5c] (D549): Only verified Parcels exist: a Parcel or a receipt not signed by a trusted peer (or the postman's own federation) is dropped by the receiving postman, logged and counted, never delivered.
- `parcels/addressing/id` [decided M5.5d] (D549): A Parcel's ID is computed from the sending run, node and map index (a task's send: the attempt's task, map index and a counter), so a retry sends the same ID and the inbox drops the repeat.

## routing

- `parcels/routing/topic` [decided M5.5c] (D549): Each postman reads only its own federation's parcel topic, `<prefix>.post.<federation>` (Kafka; on RabbitMQ the routing key `.post.<federation>`, its queue bound to that key only), which carries Parcels addressed to the federation and receipts and replies to Parcels it sent; it publishes to another federation's topic, never reads it. A topic name over Kafka's 249 characters is refused at start.
- `parcels/routing/kinds` [decided M5.5c] (D549): What travels on a parcel topic says what it is in a header, `schedr-kind` (`parcel`, `reply`, `probe`, `receipt`), signed with the rest of the envelope (`messages/bus/envelope`); a probe carries a Parcel's ID and no data.
- `parcels/routing/own-federation` [decided M5.5c] (D549): A postman delivers a Parcel to its own deployments with the addressed sender name directly, and publishes it on its own federation's topic too (when it has a bus) for the federation's other postmen; it drops its own publishes read back (`messages/bus/own`).
- `parcels/routing/not-addressed` [decided M5.5c] (D549): A postman serving no deployment with the addressed sender name ignores the Parcel: no delivery, no receipt.
- `parcels/routing/resend` [decided M5.5c] (D549, DN101): A sent Parcel stays in its deployment's outbox, under its limits (`messages/sending/outbox`: past `outbox_max` a send is refused with 429, nothing dropped), until the receipt its sender waits for arrives: before `delivered` it is resent whole with the same ID, after it (waiting for `read`) a probe is sent; repeats back off from 10 s doubling to 5 min (hidden) and stop at that receipt or at the Parcel's deadline, whichever comes first: the node's `max_wait` end, or `outbox_max_age` from sending for a send from code; nothing is repeated past the deadline.

## receipts

- `parcels/receipts/kinds` [decided M5.5c] (D549): A Parcel's receipts are `delivered` (a depot stored it), `read` (a run settled it) and `expired` (aged out unread, or returned `[parcels] max_returns` times, the receipt saying which); each is signed by the receiving postman and sent on the sender federation's topic; a receipt is shown on the sending run at once.
- `parcels/receipts/current-state` [decided M5.5c] (D549): The receiving side answers every Parcel, repeat or probe with the Parcel's current state (`delivered`, `read` or `expired`), never ignoring a repeat, so a lost receipt costs one more round; receipts need no acknowledgement of their own.
- `parcels/receipts/tombstones` [decided M5.5c] (D549, DN101): A deployment keeps a read or expired Parcel's ID and state (no data) until the Parcel's deadline and a margin for clock skew (1 h, hidden), as long as its sender may still repeat it, whatever its `max_wait`, so a late repeat is answered with its state and never stored as new.
- `parcels/receipts/hints` [decided M5.5c] (D549): A postman whose deployment with the addressed sender name has no such depot, no reader of it accepting the sender, or (for a reply) no longer keeps the Parcel answered, drops it and sends a `not here` hint naming itself; one whose depot is full (`parcels/depots/stored`) sends a `full` hint. A hint is shown on the sending run and never ends a wait: no one knows a federation's whole membership, so only presence is proven, and the next repeat tries again.
- `parcels/receipts/first-wins` [decided M5.5c] (D549): Where several deployments share the addressed sender name, the first `delivered` (or `read`) received counts; the rest are recorded.

## depots

- `parcels/depots/declared` [decided M5.5d] (D549): `Depot("orders")` declares a depot in DAG code; a deployment's depots and the senders their readers accept are gathered when its DAGs are parsed (paused DAGs included), as listening is (`messages/receiving/listening`); one name in several files is one depot.
- `parcels/depots/stored` [decided M5.5c] (D549): A depot stores a Parcel unread only when one of its readers accepts its sender, once by ID; an unread Parcel ages out after `[messages] inbox_max_age` (7 days) with an `expired` receipt. A depot holds at most `[parcels] depot_per_sender` (10,000) unread and held Parcels per sender; at the cap it refuses the new one (a `full` hint) and never pushes one out.
- `parcels/depots/readers` [decided M5.5d] (D549): `orders.parcels(sender, key=None, in_reply_to=None, all=False, most=1000)` selects Parcels: the sender first or `sender=`, in the forms of `messages=` (`acme-us/prod-us`, `acme-us/*`, `*/prod-us`, `*/*`, a list), no `Messages` values; `all=True` takes every unread match, at most `most`, as a list, else the oldest one.
- `parcels/depots/uses` [decided M5.5d] (D549): A depot's reader is a trigger (`Dag(trigger=orders.parcels(...))`, one run per Parcel), a wait the master holds (`wait_for(orders.parcels(...))`, no worker or slot, `Waited` and `max_wait` as any wait), a sensor's or trigger function's `wait_for=` (handed the Parcel; `NOT_YET` returns it unread), and `orders.collect(...)` in a task or `schedr-ctx depots collect` in a script, through the agent.
- `parcels/depots/held` [decided M5.5d] (D549): A Parcel taken by any reader is held for its run: no other reader gets it, it doesn't age, the inbox's caps never push it out; when the run settles it, it is read and its `read` receipt sent; when the run fails or is cancelled first, it returns unread. No limit on holding: the run's own limits end a stuck one.
- `parcels/depots/settled-by` [decided M5.5d] (D549): A reader may name the step that settles its Parcels (`settled_by=store`), which must come after it in the graph (checked at parse); without it the run's end settles them.
- `parcels/depots/max-returns` [decided M5.5c] (D549): A Parcel returned unread `[parcels] max_returns` times (3) is dropped with an `expired` receipt saying so, so one that always fails its run can't start runs forever.
- `parcels/depots/page` [decided M5.5d] (D549): A deployment shows its depots with their unread and held Parcels, each held one with the run holding it.

## sending

- `parcels/sending/node` [decided M5.5d] (D549): `Parcel(to=, depot=, data=, key=, in_reply_to=, wait_for=Delivered)` is a node the master sends and holds without a worker or slot, as a `TriggerDagOperator`: its data from upstream, it ends `Delivered` or `Read` (`wait_for=Read`) on the first such receipt, else `TimedOut` at `max_wait`, grey, the run successful (`wait-steps/steps/timed-out-grey`), routable with `.on(...)`.
- `parcels/sending/from-code` [decided M5.5d] (D549): A task sends with `schedr.parcel(to, depot, data, key=)` and a script with `schedr-ctx parcels send`, returning the Parcel's ID once it is in the outbox, waiting for nothing.

## replies

- `parcels/replies/reply` [decided M5.5d] (D549): `parcel.reply(data)` sends a new Parcel to the received one's sender with `in_reply_to` filled; it travels on the sender federation's topic to the answered Parcel's ID, not to a depot, and is itself a Parcel, with its receipts, that can be answered.
- `parcels/replies/box` [decided M5.5d] (D549): Each sent Parcel has a reply box, read as a depot is (`wait_for(sent.replies())`, `sent.replies(all=True)`, held and settled the same way); it opens when the Parcel is sent and closes when the sending run ends: replies unread then are `expired`, later ones get the `not here` hint.
