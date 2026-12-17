package schedr_test

import (
	"encoding/json"
	"fmt"
	"log"
	"time"

	schedr "github.com/ptutak/schedr/go"
)

// A Parcel signed by one federation's postman and opened by another's.
func Example() {
	key, err := schedr.GenerateKey()
	if err != nil {
		log.Fatal(err)
	}
	topics := schedr.KafkaTopics(schedr.DefaultPrefix)
	signer := schedr.Signer{Key: key, Federation: "acme-eu", Postman: "bridge", Topics: topics}
	parcel := &schedr.Parcel{
		ID:        schedr.NewID(),
		Addressee: schedr.Address{Federation: "acme-us", Sender: "prod-us"},
		Depot:     "orders",
		Data:      json.RawMessage(`{"order": 1}`),
		Deadline:  time.Now().Add(time.Hour),
	}
	envelope, err := signer.SealItem("prod-eu", parcel)
	if err != nil {
		log.Fatal(err)
	}

	// On the other side, the key listed as acme-eu's.
	reader, err := schedr.NewReader(topics, "acme-us", "postman", nil, []schedr.Peer{
		{Name: "acme-eu", Keys: []schedr.PublicKey{key.Public()}},
	})
	if err != nil {
		log.Fatal(err)
	}
	opened, err := reader.OpenItem(envelope)
	if err != nil {
		log.Fatal(err)
	}
	got := opened.Item.(*schedr.Parcel)
	fmt.Println(opened.From, got.Depot, string(got.Data))
	// Output: acme-eu/prod-eu orders {"order":1}
}
