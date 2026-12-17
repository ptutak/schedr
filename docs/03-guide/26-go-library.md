# Messages and Parcels from Go

Between federations, messages and Parcels travel on a bus in a format any program may implement.
This page describes that format, and the Go module that implements it:
`github.com/ptutak/schedr/go`. Use it to let a system that isn't schedr send Parcels to a depot,
answer them, carry messages between two buses, or watch what goes by. How schedr's own postmen do
it is in [Messages between deployments](24-messages.md) and [Parcels between
deployments](25-parcels.md).

To a schedr deployment such a program is a federation like any other: its postman lists the
program's public key under the federation's name, `[[postman.peers]]`, and the program lists that
postman's.

```bash
go get github.com/ptutak/schedr/go        # Go 1.26 or later
```

## Sending a Parcel

```go
key, err := schedr.ReadKey("postman.pem") // schedr-postman keys new, or openssl genpkey
topics := schedr.KafkaTopics(schedr.DefaultPrefix) // or RabbitMQTopics
signer := &schedr.Signer{Key: key, Federation: "globex", Postman: "orders-bridge", Topics: topics}
sender := &parcels.Sender{Store: &parcels.MemorySent{}}

parcel := &schedr.Parcel{
    ID:        schedr.NewID(),
    Addressee: schedr.Address{Federation: "acme", Sender: "prod-eu"},
    Depot:     "orders",
    Data:      json.RawMessage(`{"order": 1}`),
    Deadline:  time.Now().Add(time.Hour),
}
_, err = sender.Send(ctx, "shop", parcel, schedr.AwaitsRead, time.Now())
```

`Send` publishes nothing. The program asks now and then what is due and publishes it, so a Parcel
goes out again until its receipt comes or its deadline passes:

```go
due, err := sender.Due(ctx, time.Now(), 100)
for _, out := range due {
    envelope, err := signer.SealItem(out.From, out.Item) // for its addressee's topic
    err = bus.Publish(ctx, envelope)
    err = sender.Carried(ctx, out.Item.About()) // once every bus has it
}
```

Send a Parcel again after a restart under the ID it had. `schedr.Sending` computes an ID from the
work it belongs to, as schedr does for a task's, so a retry needs to remember nothing.

## Receiving: receipts and Parcels

A federation's Parcels, replies, probes and receipts all come on one topic of its own,
`topics.Parcels("globex")`:

```go
own := key.Public()
reader, err := schedr.NewReader(topics, "globex", "orders-bridge", &own, []schedr.Peer{
    {Name: "acme", Keys: []schedr.PublicKey{acmeKey}},
})
bus, err := kafka.New(kafka.Config{
    Brokers: []string{"kafka:9092"},
    Topics:  []string{topics.Parcels("globex")},
    Group:   topics.Reader("globex", "orders-bridge"),
})
receiver := &parcels.Receiver{Name: "shop", Store: &parcels.MemoryReceived{}, Sent: sender.Store}

received, err := bus.Read(ctx, 100)
for _, one := range received {
    opened, err := reader.OpenItem(one.Envelope)
    if err != nil {
        continue // not verified, its own, or not an item of this topic: dropped
    }
    if _, ok := opened.Item.(*schedr.Receipt); ok {
        sent, err := sender.Receive(ctx, opened) // sent.State, sent.Reason
        continue
    }
    taken, err := receiver.Take(ctx, opened, time.Now())
    // Publish taken.Receipt for opened.From, if there is one; then, if taken.New, handle the Parcel:
    receipt, err := receiver.Read(ctx, taken.Key, time.Now())
    // or: receiver.Refuse(ctx, taken.Key, "no such customer", time.Now())
}
err = bus.Done(ctx, received...)
```

`OpenItem` gives only verified items; `OpenMessage` gives an unverified message too, saying why in
`Unverified`, as a deployment takes one with `messages=ANYONE`. Both drop what was published on another
topic than its own, as a postman does: who may write to one topic may not be allowed to write to another.
A message may come more than once, under one `ID`: remember the ones handled lately.

`Receiver` takes what is for its `Name`, each Parcel once per sender and ID, and a reply only from the
deployment its Parcel went to. It answers every repeat and probe with the Parcel's state, refuses a
deadline further than 7 days ahead (`too_far`), and remembers a Parcel until its sender can ask no
more; after that the same one, published again by whoever kept a copy, isn't taken (`too_late`).

`Accept` says which Parcels it takes; what it turns down there is a hint, and its sender tries again.
To turn one down for good, take it and `Refuse` it: its sender's node ends
[`Refused`](../02-dags/26-parcels.md#refusing-a-parcel).

The stores in memory forget when the program ends. A program that must not take a Parcel twice, or
lose one it sent, implements `parcels.ReceivedStore` and `parcels.SentStore` over its database;
`schedr.MarshalItem` and `UnmarshalItem` write and read an item.

## Standing in for a postman

Package `mailbox` calls a deployment's mailbox port as its postman does: `Outbox`, `Ack`, `Deliver`
for messages; `Items`, `DeliverItems`, `Receipts` for Parcels. Use it for a bus schedr has no driver
for. `schedr.Merge` turns the answers of several deployments that share a sender name into the
receipts to send back. One copy of a postman fetches at a time: another gets a `HeldError`.

Package `postmanconfig` writes a schedr-postman's configuration, for a program that deploys one.

## The format

Every item is an **envelope**: a payload and headers. On Kafka the payload is the record's value and
each header a record header; on RabbitMQ they are the message's body and headers, published on the
exchange `schedr` with the topic as routing key.

| Header | What it holds |
|---|---|
| `schedr-federation` | The federation it is of. |
| `schedr-sender` | The sender name of the deployment that sent it. |
| `schedr-postman` | The id of the postman that published it. |
| `schedr-key-id` | The signing key's fingerprint: the SHA-256 of its 32 public bytes, hex. |
| `schedr-signature` | The Ed25519 signature, base64. |
| `schedr-kind` | On a Parcel topic: `parcel`, `reply`, `probe` or `receipt`. A message has none. |

**The signature** covers these parts in this order, each preceded by its length as 8 bytes,
big-endian: the federation, the sender, the postman, the payload's exact bytes, the topic or routing
key it is published on, and the kind if there is one. Sign and verify the bytes as they travel, never
JSON written again.

**The payload** is a JSON object:

| Kind | Fields |
|---|---|
| A message | `id`, `name`, `key`, `data`, `at`, `annotations` |
| `parcel` | `kind`, `id`, `to_federation`, `to_sender`, `depot`, `key`, `in_reply_to`, `data`, `deadline`, `annotations` |
| `reply` | `kind`, `id`, `to_federation`, `to_sender`, `in_reply_to`, `key`, `data`, `deadline`, `annotations` |
| `probe` | `kind`, `id`, `to_federation`, `to_sender`, `deadline` |
| `receipt` | `kind`, `parcel_id`, `to_federation`, `to_sender`, `said`, `reason`, `dag`, `at` |

`key`, `in_reply_to` of a `parcel`, `annotations`, `reason` and `dag` are left out when there is none.
Times are RFC 3339, at most nine digits of a second, written in UTC. An ID is a UUID.

**Topics.** What comes on another topic than its own is dropped, its signature holding or not. A
message goes to the prefix and its name's first segment on Kafka (`schedr-orders` for
`orders.paid`), and is routed by the prefix and its whole name on RabbitMQ. A Parcel topic's item goes
to `<prefix>.post.<federation>`, the federation it is for. The prefix is `schedr-` unless the postmen
are configured with another.

**It only grows.** The format has no version. A later schedr may add a field, a header, a kind or a
receipt's word; what is signed today stays as it is. So ignore a field or a header you don't know,
drop an item of a kind you don't know, and keep a receipt's word you don't know as a hint: it says
nothing about the Parcel's state. schedr does the same from 1.6.0; before, it refused an item on a
Parcel topic with a field it didn't know.

**Test vectors.** [`go/testdata/wire.json`](https://github.com/ptutak/schedr/blob/main/go/testdata/wire.json)
holds envelopes with what they sign and what a reader makes of each, answers with the receipts they
come to, and Parcel IDs, written by schedr's own code. An implementation in another language can
check itself against it, as the Go module does.
