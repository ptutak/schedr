// Package schedr makes, signs, verifies and reads what schedr's deployments exchange between
// federations: messages (events sent to whoever listens) and Parcels (data sent to one depot of
// one deployment, and answered with receipts). A program using it can stand in for a federation's
// postman on a bus, answer Parcels, carry them, or only watch them.
//
// What travels is an [Envelope]: a JSON payload and schedr-* headers, one of them an Ed25519
// signature over the others, the payload's exact bytes and where it is published. [Signer] makes
// envelopes; [Reader] opens them, telling a verified one from any other.
//
//	key, err := schedr.ReadKey("postman.pem")
//	signer := schedr.Signer{
//		Key: key, Federation: "acme-eu", Postman: "bridge",
//		Topics: schedr.KafkaTopics(schedr.DefaultPrefix),
//	}
//	parcel := &schedr.Parcel{
//		ID: schedr.NewID(), Addressee: schedr.Address{Federation: "acme-us", Sender: "prod-us"},
//		Depot: "orders", Data: json.RawMessage(`{"order": 1}`), Deadline: time.Now().Add(time.Hour),
//	}
//	envelope, err := signer.SealItem("prod-eu", parcel)
//
// The format has no version and only grows: a field or a header a reader doesn't know is ignored,
// and what is signed today never changes. The vectors in testdata/wire.json, written by schedr
// itself, hold this package to it.
//
// Around it: package parcels keeps the rules of sending and receiving Parcels (repeats, receipts,
// what is remembered and for how long) over a store of yours; bus/kafka and bus/rabbitmq put
// envelopes on the buses schedr-postman uses; mailbox calls a deployment's mailbox port, as its
// postman does; postmanconfig writes a postman's configuration.
package schedr
