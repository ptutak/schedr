# Parcels between deployments

This page explains how a Parcel travels from one deployment to another, what each side keeps,
what is guaranteed, and what you see when something fails. Writing DAGs that send and read
them is in [Parcels](../02-dags/26-parcels.md); the postman and the buses they share with
messages are in [Messages between deployments](24-messages.md).

## Events are UDP, Parcels are TCP

| | Events and messages | Parcels |
|---|---|---|
| Addressed to | Whoever listens to the name, in any deployment | One depot of one deployment (`federation/sender`) |
| Delivery | Sent and forgotten: one nobody takes is gone | Repeated until its sender is told what became of it |
| The sender learns | Nothing (a warning when nobody listens) | `delivered`, `partly_read`, `read`, `refused`, `expired`; hints |
| Taken by | Every DAG listening, any number of times | Each DAG reading the depot, once |
| Unverified senders | Delivered, taken only with `messages=ANYONE` | Dropped: only verified Parcels exist |

A Parcel travels the same way a message does (the outbox, the postmen, the buses), with
receipts coming back the same way.

## A Parcel's way

```text
run in eu: Parcel(to="acme-us/prod-us", depot="orders", ...)
  -> outbox (deployment eu)                kept, repeated until its receipt
  -> postman acme fetches it, signs it     GET /outbox on eu's mailbox port
  -> on the bus, topic of federation acme-us
  -> postman acme-us reads it, checks the signature, delivers it
                                           POST /inbox on prod-us's mailbox port
  -> depot `orders` stores it once, a copy for each DAG reading it
  -> receipt `delivered`, signed, back on acme's topic
  -> postman acme hands it to eu           the run's Parcel node ends Delivered
  ... a run in prod-us takes the copy, and settles it ...
  -> receipt `read` naming the DAG         a node waiting for Read ends Read
```

1. **Sending.** A `Parcel` node, a task (`schedr.parcel`, `parcel.reply`), a script
   (`schedr-ctx parcels send`) or a person (`schedr parcels send`) puts the Parcel in the
   outbox with an ID, its address, its data and its sender's deadline: the node's `max_wait`
   end, or `[messages] outbox_max_age` from sending otherwise. A deployment without a sender
   name sends none.
2. **Repeating.** Until the receipt its sender waits for, the outbox sends it again with the
   same ID: whole before `delivered`, then only a probe (its ID, no data) while it waits for
   `read`. Whole too until its postman says every bus it has took it (`carried`): a postman
   delivers to its own deployments directly and publishes for its federation's other postmen,
   and a bus down then would otherwise drop that publish for good (B340); one that took it
   already drops the repeat by ID. Repeats back off from 10 s, doubling, to 5 min, and stop
   once the receipt and the carriage are in, or at the deadline, whichever comes first. At most `[parcels] outbox_max` (100,000) Parcels repeat
   at once; past it a send is refused with 429, nothing dropped. Messages have their own
   limit, so Parcels piling up for a federation out of reach never block them.
3. **Routing.** Each postman reads only its own federation's Parcel topic,
   `<prefix>.post.<federation>` on Kafka (on RabbitMQ the routing key `.post.<federation>`),
   and publishes a Parcel on the addressed federation's. Within its own federation it delivers
   directly. What travels says what it is (`parcel`, `reply`, `probe`, `receipt`) in a signed
   header. A postman ignores a field it doesn't know (1.6.0 and later) and drops an item of a
   kind it doesn't know, counted in `schedr_postman_bus_dropped{bus,why}`. A Parcel's
   [annotations](../02-dags/26-parcels.md#annotations) go with it on the bus and stop at the
   receiving postman.
4. **Receiving.** The addressed deployment's depot stores the Parcel once per sender and ID,
   with a copy for each DAG whose reader accepts the sender. A repeat, a probe or a late copy
   of one it has is answered with the Parcel's current state, never stored again.
5. **Answering.** The receiving postman signs each receipt and sends it back on the sender's
   federation topic, where the sending deployment records it, by deployment and DAG, and shows
   it on the sending run at once.

## Receipts and hints

| Receipt | Meaning |
|---|---|
| `delivered` | A depot stored it. |
| `partly_read` | Some DAGs' copies were read, not all (`ReadBy.ALL`). |
| `partly_read_final` | As `partly_read`, and no counted copy is left open: the rest expired or were refused. |
| `read` | The depot's read rule was met. |
| `refused` | No copy was read, none is left open, and a reading run [refused](../02-dags/26-parcels.md#refusing-a-parcel) its own, saying why. |
| `expired` | No copy was read, and every one aged out unread or came back `max_returns` times. |

A copy's `read`, `expired` or `refused` names the DAG it concerns. A receipt needs no acknowledgement: a
lost one is answered again at the next repeat. The state only moves forward: `delivered`, then
`partly_read`, then `read` or `partly_read_final`; `expired` or `refused` only from `delivered`.
Either one implies `delivered`: coming first, it counts as both, so a node waiting for `Delivered`
ends `Delivered`. Only a run refuses: what a deployment can't take at its door is a hint, as another
deployment of the same name may take it.

A hint tells the sender why a Parcel wasn't stored, and never ends a wait (nobody knows a
federation's whole membership, so only presence is proven; the next repeat tries again):

| Hint | When |
|---|---|
| `not here` | The addressed deployment has no such depot, no reader of it accepting the sender, or, for a reply, no longer keeps the Parcel answered. |
| `too_far` | The Parcel's deadline lies further than `[parcels] longest_wait` (7 days) and a clock-skew margin from its arrival; it isn't stored. |
| `too_late` | It is new here, but its deadline and the margin have passed: this deployment may have had it and forgotten it, so it isn't taken again. |
| `full` | Every DAG reading the depot holds its cap of that sender's copies. |

A word a newer version adds is kept as a hint, with its reason, and ends no wait. A deployment
older than 1.6.0 drops a `refused` receipt, and its node ends `TimedOut` as before.

Several deployments may share one sender name, as one role: each gets the Parcel and may
process it, the first `delivered` counts, and every receipt is recorded. A deployment that must
process each Parcel once has a name of its own.

## What each side keeps

| Where | What | How long |
|---|---|---|
| Sender's outbox | The Parcel, its receipts and hints | Until its deadline and its run's end; a sent Parcel whose run still holds replies open is kept until a round closes its box. |
| Receiver's depot | The Parcel's data, a copy per DAG | Until every copy is read, expired or refused. |
| Receiver, afterwards | The Parcel's ID and state, no data | Until its sender's deadline and a skew margin (1 h), so a late repeat is answered, never stored as new. |

## Held copies and the master

A reader's take holds a copy for its run. The master settles held copies in its round:

- **Marking.** A run is marked open (`runs.parcels_open`) in the transaction that has it take a
  copy or send a Parcel (which opens its reply box); only the master writes marks. A run is
  written once however many it takes or sends.
- **A round's settling.** The assign part reads the open runs that ended, a batch at a time
  through an index of exactly those, reads or returns their held copies, closes their reply
  boxes (their unread replies expire), and clears the mark of each with nothing left. A backlog
  costs a batch a round. Only ended runs are settled, nothing moving any more: a copy is read if
  its reader's `settled_by` step succeeded, or without one if the run succeeded; else it
  returns unread. One a task refused is refused, either way: the refusal is stored on the copy
  while it is held, so a failover loses none.
- **Reply boxes.** A reply's copy records the run whose box it is in, and a delivery writes
  no mark and takes no lock on runs, so it never waits on the master. A reply stored just as
  its run's box closed (its run ending at that moment) is closed by the next full pass.
- **The full pass.** The retention job settles every held copy and reply box of a run that
  ended or is gone, for what no round reads: a copy whose run is gone, a reply that came as its
  box closed. Marks are stored, so a master starting or taking the lead loses nothing.
- **Without Parcels.** The round's probe checks two empty indexes; nothing else is read.

## The guarantee

While its sender keeps a Parcel (its deadline), the Parcel is either stored by the addressed
depot once, its sender told `delivered`, or its sender is told it wasn't (`TimedOut`,
`expired`, `refused`): never lost without its sender knowing. Each depot stores it once; a run processes
it at least once (a run that fails returns its copy for the next). Provided a trusted path
between the two federations exists within that time and both databases keep their data. See
[Guarantees](18-guarantees.md).

## When something fails

| What happens | What you see |
|---|---|
| No postman, or no path to the other federation | The Parcel repeats until its deadline, then the node ends `TimedOut`; the outbox shows it waiting. |
| The bus loses the Parcel or its receipt | The next repeat brings it, or a receipt of its current state. |
| The receiving deployment has no such depot or reader | A `not here` hint on the sending run; repeats go on until the deadline. |
| A depot is full | A `full` hint; the next repeat tries again. Nothing stored is pushed out. |
| The run holding a copy fails | The copy goes back unread for that DAG; after `max_returns` returns it expires. |
| A run refuses a Parcel | `refused` with its reason on the sending run; a node waiting for `Read` ends `Refused`, grey. |
| The master fails over | The new master's rounds settle the marked runs that ended; nothing is kept in memory. |
| A signature isn't trusted | The Parcel or receipt is dropped, logged and counted; never delivered. |
