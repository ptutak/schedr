package postmanconfig

import (
	"testing"

	schedr "github.com/ptutak/schedr/go"
)

func TestAConfigurationIsWritten(t *testing.T) {
	key, err := schedr.ParsePublicKey("iojjw3BYp70zVzZ0P/LvJ3bk8yGQUW8UBGSGcXfb5FQ=")
	if err != nil {
		t.Fatal(err)
	}
	postman := Postman{
		ID: "acme-postman", Federation: "acme", KeyFile: "/etc/key.pem", ViewPort: 8090,
		Deployments: []Deployment{{Name: "eu", URL: "http://eu:8081", TokenFile: "/run/eu"}, {Name: "us", URL: "http://us"}},
		Peers:       []schedr.Peer{{Name: "globex", Keys: []schedr.PublicKey{key}}},
		Buses: []Bus{
			{Name: "main", Kafka: map[string]string{"client.id": "a\"b\\\n", "bootstrap.servers": "k:9092", "sasl.password_file": "/run/k"}},
			{Name: "spare", Prefix: "x-", RabbitMQ: &RabbitMQ{URL: "amqp://me@r", PasswordFile: "/run/r"}},
		},
	}
	text, err := postman.TOML()
	if err != nil {
		t.Fatal(err)
	}
	want := `[postman]
id = "acme-postman"
federation = "acme"
key_file = "/etc/key.pem"
view_port = 8090

[[postman.deployments]]
name = "eu"
url = "http://eu:8081"
token_file = "/run/eu"

[[postman.deployments]]
name = "us"
url = "http://us"

[[postman.peers]]
name = "globex"
keys = ["iojjw3BYp70zVzZ0P/LvJ3bk8yGQUW8UBGSGcXfb5FQ="]

[[postman.buses]]
name = "main"
kind = "kafka"
[postman.buses.kafka]
"bootstrap.servers" = "k:9092"
"client.id" = "a\"b\\\u000A"
"sasl.password_file" = "/run/k"

[[postman.buses]]
name = "spare"
kind = "rabbitmq"
prefix = "x-"
[postman.buses.rabbitmq]
url = "amqp://me@r"
password_file = "/run/r"
`
	if string(text) != want {
		t.Errorf("got\n%s", text)
	}
}

func TestWhatCantWorkIsRefused(t *testing.T) {
	for name, postman := range map[string]Postman{
		"no id":            {Federation: "acme"},
		"a federation":     {ID: "p", Federation: "acme/eu"},
		"no key":           {ID: "p", Federation: "acme", Buses: []Bus{{Name: "b", Kafka: map[string]string{"a": "b"}}}},
		"no bus kind":      {ID: "p", Federation: "acme", KeyFile: "k", Buses: []Bus{{Name: "b"}}},
		"a Kafka password": {ID: "p", Federation: "acme", KeyFile: "k", Buses: []Bus{{Name: "b", Kafka: map[string]string{"bootstrap.servers": "k", "sasl.password": "x"}}}},
		"no brokers":       {ID: "p", Federation: "acme", KeyFile: "k", Buses: []Bus{{Name: "b", Kafka: map[string]string{"client.id": "k"}}}},
		"a password":       {ID: "p", Federation: "acme", KeyFile: "k", Buses: []Bus{{Name: "b", RabbitMQ: &RabbitMQ{URL: "amqp://me:x@r"}}}},
		"two bus kinds":    {ID: "p", Federation: "acme", KeyFile: "k", Buses: []Bus{{Name: "b", Kafka: map[string]string{"a": "b"}, RabbitMQ: &RabbitMQ{}}}},
		"a deployment":     {ID: "p", Federation: "acme", Deployments: []Deployment{{Name: "eu"}}},
		"a peer of no key": {ID: "p", Federation: "acme", Peers: []schedr.Peer{{Name: "globex"}}},
	} {
		if _, err := postman.TOML(); err == nil {
			t.Errorf("%s: written", name)
		}
	}
}
