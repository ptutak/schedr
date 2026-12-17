//go:build integration

// The buses against real brokers (`make test-integration` starts them): SCHEDR_TEST_KAFKA, a broker's
// host:port; SCHEDR_TEST_RABBITMQ, a broker's amqp:// URL, its user's password in the file
// SCHEDR_TEST_RABBITMQ_PASSWORD_FILE.
package bus_test

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	schedr "github.com/ptutak/schedr/go"
	"github.com/ptutak/schedr/go/bus"
	"github.com/ptutak/schedr/go/bus/kafka"
	"github.com/ptutak/schedr/go/bus/rabbitmq"
)

func needed(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s isn't set: `make test-integration` starts the brokers and sets it", name)
	}
	return value
}

// opener makes a bus reading topic as reader, anew each call.
type opener func(t *testing.T, topic, reader string) bus.Bus

func openers(t *testing.T) map[string]opener {
	return map[string]opener{
		"kafka": func(t *testing.T, topic, reader string) bus.Bus {
			b, err := kafka.New(kafka.Config{
				Brokers: []string{needed(t, "SCHEDR_TEST_KAFKA")}, Topics: []string{topic}, Group: reader,
			})
			if err != nil {
				t.Fatal(err)
			}
			return b
		},
		"rabbitmq": func(t *testing.T, topic, reader string) bus.Bus {
			b, err := rabbitmq.New(rabbitmq.Config{URL: rabbitURL(t), Topics: []string{topic}, Queue: reader})
			if err != nil {
				t.Fatal(err)
			}
			return b
		},
	}
}

// read reads until it has count envelopes, or the test's time is up.
func read(t *testing.T, ctx context.Context, b bus.Bus, count int) []bus.Received {
	t.Helper()
	var all []bus.Received
	for len(all) < count {
		received, err := b.Read(ctx, count-len(all))
		if err != nil {
			t.Fatalf("after %d: %v", len(all), err)
		}
		all = append(all, received...)
	}
	return all
}

func payloads(received []bus.Received) []string {
	var payloads []string
	for _, one := range received {
		payloads = append(payloads, string(one.Envelope.Payload))
	}
	return payloads
}

// What is published is read as it was, in order; what was done isn't read again by the same reader
// after a restart, what wasn't, and all after it on Kafka, is.
func TestABusCarriesEnvelopesAsTheyAre(t *testing.T) {
	for name, open := range openers(t) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			topic := fmt.Sprintf("go-%d.post.acme", time.Now().UnixNano())
			reader := topic + "-reader"
			first := open(t, topic, reader)
			publish := func(payload string) *schedr.Envelope {
				return &schedr.Envelope{
					Topic: topic, Key: "k", Payload: []byte(payload), Headers: map[string]string{
						schedr.HeaderFederation: "acme", schedr.HeaderKind: "probe", schedr.HeaderSignature: "é==",
					},
				}
			}
			// A new reader starts at the end: sent until one is read. It ends with nothing done, so its
			// next copy reads that one again, not only what comes after.
			var begun []bus.Received
			for len(begun) == 0 {
				if err := first.Publish(ctx, publish("warm")); err != nil {
					t.Fatal(err)
				}
				quick, stop := context.WithTimeout(ctx, 3*time.Second)
				received, err := first.Read(quick, 10)
				if err != nil && quick.Err() == nil {
					t.Fatal(err)
				}
				stop()
				begun = received
			}
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			first = open(t, topic, reader)
			for _, one := range read(t, ctx, first, len(begun)) {
				if got := string(one.Envelope.Payload); got != "warm" {
					t.Errorf("read again: %s", got)
				}
				if err := first.Done(ctx, one); err != nil {
					t.Fatal(err)
				}
			}
			if err := first.Publish(ctx, publish("one"), publish("two"), publish("three")); err != nil {
				t.Fatal(err)
			}
			var received []bus.Received
			for len(received) < 3 {
				for _, one := range read(t, ctx, first, 1) {
					// A warm one late is done with and left out.
					if string(one.Envelope.Payload) == "warm" {
						if err := first.Done(ctx, one); err != nil {
							t.Fatal(err)
						}
						continue
					}
					received = append(received, one)
				}
			}
			if got := payloads(received); !reflect.DeepEqual(got, []string{"one", "two", "three"}) {
				t.Errorf("got %v", got)
			}
			want := publish("one").Headers
			if got := received[0].Envelope; got.Topic != topic || !reflect.DeepEqual(got.Headers, want) {
				t.Errorf("got %s, %v", got.Topic, got.Headers)
			}
			// The third done before the second: the second is read again.
			if err := first.Done(ctx, received[0], received[2]); err != nil {
				t.Fatal(err)
			}
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			second := open(t, topic, reader)
			defer second.Close()
			again := read(t, ctx, second, 1)
			if got := payloads(again); got[0] != "two" {
				t.Errorf("read again: %v", got)
			}
		})
	}
}

func rabbitURL(t *testing.T) string {
	t.Helper()
	at, err := url.Parse(needed(t, "SCHEDR_TEST_RABBITMQ"))
	if err != nil {
		t.Fatal(err)
	}
	password, err := os.ReadFile(needed(t, "SCHEDR_TEST_RABBITMQ_PASSWORD_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	at.User = url.UserPassword(at.User.Username(), strings.TrimSpace(string(password)))
	return at.String()
}

// stalling is a socket whose writes wait, once stalled, until it is closed: a broker that takes no more.
type stalling struct {
	net.Conn
	stalled atomic.Bool
	closed  chan struct{}
	once    sync.Once
}

func (s *stalling) Write(bytes []byte) (int, error) {
	if s.stalled.Load() {
		<-s.closed
		return 0, net.ErrClosed
	}
	return s.Conn.Write(bytes)
}

func (s *stalling) Close() error {
	s.once.Do(func() { close(s.closed) })
	return s.Conn.Close()
}

// A context that ends, and Close, end what waits for a RabbitMQ that takes no more; the next call
// connects again, and what wasn't acknowledged is read again.
func TestARabbitMQThatStallsKeepsNobodyWaiting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var last atomic.Pointer[stalling]
	client := amqp.Config{Dial: func(network, address string) (net.Conn, error) {
		socket, err := amqp.DefaultDial(10*time.Second)(network, address)
		if err != nil {
			return nil, err
		}
		last.Store(&stalling{Conn: socket, closed: make(chan struct{})})
		return last.Load(), nil
	}}
	topic := "schedr-go-stall-" + schedr.NewID()
	b, err := rabbitmq.New(rabbitmq.Config{URL: rabbitURL(t), Client: client, Topics: []string{topic}, Queue: topic})
	if err != nil {
		t.Fatal(err)
	}
	sent := &schedr.Envelope{Topic: topic, Payload: []byte("{}"), Headers: map[string]string{"schedr-a": "b"}}
	if err := b.Publish(ctx, sent); err != nil {
		t.Fatal(err)
	}
	received, err := b.Read(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	for what, call := range map[string]func(context.Context) error{
		"Done":    func(short context.Context) error { return b.Done(short, received...) },
		"Publish": func(short context.Context) error { return b.Publish(short, sent) },
	} {
		last.Load().stalled.Store(true)
		short, stop := context.WithTimeout(ctx, 200*time.Millisecond)
		began := time.Now()
		if err := call(short); err == nil {
			t.Errorf("%s: no error", what)
		}
		if took := time.Since(began); took > 5*time.Second {
			t.Errorf("%s took %s", what, took)
		}
		stop()
		if received, err = b.Read(ctx, 1); err != nil || len(received) != 1 {
			t.Fatalf("after %s: %v, %v", what, received, err)
		}
	}
	last.Load().stalled.Store(true)
	began := time.Now()
	if err := b.Close(); err == nil {
		t.Error("Close: the broker said nothing, yet no error")
	}
	if took := time.Since(began); took > 15*time.Second {
		t.Errorf("Close took %s", took)
	}
}

// Readers of one Kafka group come and go while messages are published: each message is handled by
// somebody, none is lost with a partition that moved, and nobody is stuck.
func TestKafkaReadersComeAndGo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	topic := "schedr-go-moves-" + schedr.NewID()
	open := func() *kafka.Bus {
		b, err := kafka.New(kafka.Config{
			Brokers: []string{needed(t, "SCHEDR_TEST_KAFKA")}, Topics: []string{topic}, Group: topic,
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var handled sync.Map
	// read handles what comes until stop, slowly enough for partitions to move meanwhile.
	read := func(b *kafka.Bus, stop <-chan struct{}) error {
		defer b.Close()
		for {
			select {
			case <-stop:
				return nil
			default:
			}
			short, end := context.WithTimeout(ctx, time.Second)
			received, err := b.Read(short, 5)
			if err != nil && short.Err() == nil {
				end()
				return err
			}
			for _, one := range received {
				time.Sleep(2 * time.Millisecond)
				if b.Done(ctx, one) == nil {
					handled.Store(string(one.Envelope.Payload), true)
				}
			}
			end()
		}
	}
	writer, err := kafka.New(kafka.Config{Brokers: []string{needed(t, "SCHEDR_TEST_KAFKA")}})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	const most = 600
	publish := func(i int) {
		envelope := &schedr.Envelope{Topic: topic, Key: fmt.Sprint(i), Payload: []byte(fmt.Sprint(i))}
		if err := writer.Publish(ctx, envelope); err != nil {
			t.Error(err)
		}
	}
	publish(-1)
	stops, ended := []chan struct{}{}, make(chan error, 4)
	start := func() {
		stop := make(chan struct{})
		stops = append(stops, stop)
		go func() { ended <- read(open(), stop) }()
	}
	start()
	// The group is there once one was handled.
	for i := -2; ; i-- {
		publish(i)
		time.Sleep(200 * time.Millisecond)
		if _, any := handled.Load(fmt.Sprint(i)); any || ctx.Err() != nil {
			break
		}
	}
	for i := range most {
		publish(i)
		switch i {
		case 100, 200:
			start()
		case 300, 450:
			close(stops[0])
			stops = stops[1:]
		}
	}
	missing := most
	for missing > 0 && ctx.Err() == nil {
		time.Sleep(200 * time.Millisecond)
		missing = 0
		for i := range most {
			if _, ok := handled.Load(fmt.Sprint(i)); !ok {
				missing++
			}
		}
	}
	if missing > 0 {
		t.Errorf("%d of %d never handled", missing, most)
	}
	close(stops[0])
	for range 3 {
		select {
		case err := <-ended:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("a reader doesn't end")
		}
	}
}
