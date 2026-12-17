# schedr for Go

What a Go program needs to exchange messages and Parcels with [schedr](https://github.com/ptutak/schedr)
deployments over Kafka or RabbitMQ, or to carry and watch them: making, signing, verifying and
answering them, without schedr's own postman.

```bash
go get github.com/ptutak/schedr/go
```

| Package | What it does |
|---|---|
| `schedr` (the module's root) | Envelopes, keys, signatures; messages, Parcels, replies, probes and receipts as types; their limits; Parcel IDs. |
| `parcels` | The rules around Parcels: repeats and receipts for a sender; taking each once and answering its repeats for a receiver. Over a store of yours, or one in memory. |
| `bus/kafka`, `bus/rabbitmq` | The buses, as schedr-postman uses them. |
| `mailbox` | A deployment's mailbox port, called as its postman calls it. |
| `postmanconfig` | A schedr-postman's configuration, written. |

The root, `parcels`, `mailbox` and `postmanconfig` need only the standard library; a program gets a
bus's client library only by importing that bus.

How to use it: [the guide](https://ptutak.github.io/schedr/03-guide/26-go-library.html); each
package's documentation: [pkg.go.dev](https://pkg.go.dev/github.com/ptutak/schedr/go).

It is tested against what schedr itself signs and says (`testdata/wire.json`, written by schedr's own
code), and against a real schedr-postman over both buses. Its versions are its own (`go/v0.1.0`), apart
from schedr's: while it is v0, its API may still change; the format on the bus only grows.

Run its tests with `go test ./...`; `make test-integration` in the repository's root runs the ones that
need a broker.
