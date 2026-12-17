// Command peer is a federation of its own made with this library alone, for schedr's integration tests
// (crates/schedr/tests/standalone/messages.rs): it sends two Parcels to a deployment behind a real
// schedr-postman and takes what is sent to it, over a real bus.
//
//	peer run <file>     its configuration in JSON; what it learns it says on standard output, a JSON
//	                    object a line
//	peer config <file>  the postman's configuration, TOML, of a postmanconfig.Postman in JSON
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	schedr "github.com/ptutak/schedr/go"
	"github.com/ptutak/schedr/go/bus"
	"github.com/ptutak/schedr/go/bus/kafka"
	"github.com/ptutak/schedr/go/bus/rabbitmq"
	"github.com/ptutak/schedr/go/parcels"
	"github.com/ptutak/schedr/go/postmanconfig"
)

type config struct {
	Federation string         `json:"federation"`
	Sender     string         `json:"sender"`
	Postman    string         `json:"postman"`
	KeyFile    string         `json:"key_file"`
	PeerName   string         `json:"peer_name"`
	PeerKey    string         `json:"peer_key"`
	To         schedr.Address `json:"to"`
	Prefix     string         `json:"prefix"`
	Kafka      string         `json:"kafka"`
	RabbitMQ   string         `json:"rabbitmq"`
	Password   string         `json:"password_file"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "peer:", err)
		os.Exit(1)
	}
}

type peer struct {
	config   config
	signer   *schedr.Signer
	reader   *schedr.Reader
	bus      bus.Bus
	sender   *parcels.Sender
	receiver *parcels.Receiver
}

func run(ctx context.Context) error {
	if len(os.Args) != 3 {
		return errors.New("`run` or `config`, and a file")
	}
	if os.Args[1] == "config" {
		return writeConfig(os.Args[2])
	}
	p, err := open(os.Args[2])
	if err != nil {
		return err
	}
	defer p.bus.Close()
	now := time.Now()
	for _, data := range []string{`{"from": "go"}`, `{"bad": "not from go"}`} {
		parcel := &schedr.Parcel{
			ID: schedr.NewID(), Addressee: p.config.To, Depot: "orders", Data: json.RawMessage(data),
			Deadline: now.Add(5 * time.Minute), Annotations: map[string]string{"made.with": "go"},
		}
		if _, err := p.sender.Send(ctx, p.config.Sender, parcel, schedr.AwaitsRead, now); err != nil {
			return err
		}
	}
	for ctx.Err() == nil {
		if err := p.round(ctx); err != nil {
			// A broker starting up, say: tried again.
			fmt.Fprintln(os.Stderr, "peer:", err)
			time.Sleep(200 * time.Millisecond)
		}
	}
	return ctx.Err()
}

func writeConfig(path string) error {
	text, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var postman postmanconfig.Postman
	if err := json.Unmarshal(text, &postman); err != nil {
		return err
	}
	written, err := postman.TOML()
	if err != nil {
		return err
	}
	_, err = os.Stdout.Write(written)
	return err
}

func open(path string) (*peer, error) {
	text, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c config
	if err := json.Unmarshal(text, &c); err != nil {
		return nil, err
	}
	key, err := schedr.ReadKey(c.KeyFile)
	if err != nil {
		return nil, err
	}
	trusted, err := schedr.ParsePublicKey(c.PeerKey)
	if err != nil {
		return nil, err
	}
	own := key.Public()
	topics := schedr.KafkaTopics(c.Prefix)
	if c.Kafka == "" {
		topics = schedr.RabbitMQTopics(c.Prefix)
	}
	reader, err := schedr.NewReader(topics, c.Federation, c.Postman, &own,
		[]schedr.Peer{{Name: c.PeerName, Keys: []schedr.PublicKey{trusted}}})
	if err != nil {
		return nil, err
	}
	p := &peer{
		config: c, reader: reader,
		signer:   &schedr.Signer{Key: key, Federation: c.Federation, Postman: c.Postman, Topics: topics},
		sender:   &parcels.Sender{Store: &parcels.MemorySent{}, First: time.Second, Most: 2 * time.Second},
		receiver: &parcels.Receiver{Name: c.Sender, Store: &parcels.MemoryReceived{}, Accept: ordersOnly},
	}
	p.bus, err = c.bus(topics)
	return p, err
}

func ordersOnly(_ context.Context, opened *schedr.OpenedItem) (string, error) {
	if parcel, ok := opened.Item.(*schedr.Parcel); ok && parcel.Depot != "orders" {
		return parcels.NoDepot, nil
	}
	return "", nil
}

func (c *config) bus(topics schedr.Topics) (bus.Bus, error) {
	topic, reader := topics.Parcels(c.Federation), topics.Reader(c.Federation, c.Postman)
	if c.Kafka != "" {
		return kafka.New(kafka.Config{Brokers: []string{c.Kafka}, Topics: []string{topic}, Group: reader})
	}
	at, err := url.Parse(c.RabbitMQ)
	if err != nil {
		return nil, err
	}
	password, err := os.ReadFile(c.Password)
	if err != nil {
		return nil, err
	}
	at.User = url.UserPassword(at.User.Username(), strings.TrimSpace(string(password)))
	return rabbitmq.New(rabbitmq.Config{URL: at.String(), Topics: []string{topic}, Queue: reader})
}

func (p *peer) publish(ctx context.Context, sender string, item schedr.Item) error {
	envelope, err := p.signer.SealItem(sender, item)
	if err != nil {
		return err
	}
	return p.bus.Publish(ctx, envelope)
}

// round publishes what is due and handles what came.
func (p *peer) round(ctx context.Context) error {
	due, err := p.sender.Due(ctx, time.Now(), 100)
	if err != nil {
		return err
	}
	for _, out := range due {
		if err := p.publish(ctx, out.From, out.Item); err != nil {
			return err
		}
		if err := p.sender.Carried(ctx, out.Item.About()); err != nil {
			return err
		}
	}
	reading, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	received, err := p.bus.Read(reading, 100)
	if err != nil && reading.Err() == nil {
		return err
	}
	for _, one := range received {
		opened, err := p.reader.OpenItem(one.Envelope)
		if err != nil {
			say(map[string]any{"dropped": err.Error()})
			continue
		}
		if err := p.handle(ctx, opened); err != nil {
			return err
		}
	}
	return p.bus.Done(ctx, received...)
}

func (p *peer) handle(ctx context.Context, opened *schedr.OpenedItem) error {
	if receipt, ok := opened.Item.(*schedr.Receipt); ok {
		sent, err := p.sender.Receive(ctx, opened)
		if err != nil || sent == nil {
			return err
		}
		data := sent.Item.(*schedr.Parcel).Data
		say(map[string]any{"sent": data, "state": sent.State, "reason": sent.Reason, "said": receipt.Said, "dag": receipt.DAG})
		return nil
	}
	taken, err := p.receiver.Take(ctx, opened, time.Now())
	if err != nil {
		return err
	}
	if taken.Receipt != nil {
		if err := p.publish(ctx, p.config.Sender, taken.Receipt); err != nil {
			return err
		}
	}
	if !taken.New {
		return nil
	}
	parcel := opened.Item.(*schedr.Parcel)
	var order struct {
		Bad string `json:"bad"`
	}
	// Data of another shape has nothing bad in it.
	_ = json.Unmarshal(parcel.Data, &order)
	var receipt *schedr.Receipt
	if order.Bad != "" {
		receipt, err = p.receiver.Refuse(ctx, taken.Key, order.Bad, time.Now())
	} else {
		receipt, err = p.receiver.Read(ctx, taken.Key, time.Now())
	}
	if err != nil {
		return err
	}
	say(map[string]any{"took": parcel.Data, "from": opened.From, "said": receipt.Said})
	return p.publish(ctx, p.config.Sender, receipt)
}

func say(line map[string]any) {
	text, err := json.Marshal(line)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(text))
}
