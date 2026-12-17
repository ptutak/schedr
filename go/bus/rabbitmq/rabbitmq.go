// Package rabbitmq carries schedr's envelopes over RabbitMQ, as schedr-postman does: published on the
// topic exchange `schedr` with the topic as routing key, each header a message header, and read
// through a durable queue, acknowledged once handled.
package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	schedr "github.com/ptutak/schedr/go"
	"github.com/ptutak/schedr/go/bus"
)

// Exchange is the exchange every schedr postman publishes on: a durable topic exchange. The prefix in
// each routing key keeps schedr's apart from others'.
const Exchange = "schedr"

const (
	// dialTimeout is the client's own default.
	dialTimeout = 30 * time.Second
	// callTimeout is how long one call to the broker may take while a connection is set up. Not the
	// whole: binding many topics takes as long as it takes.
	callTimeout = 30 * time.Second
	// closeTimeout is how long Close waits for the broker's goodbye.
	closeTimeout = 5 * time.Second
)

// Config says which RabbitMQ and what to read there.
type Config struct {
	// URL is amqp:// or amqps://, its user and password in it.
	URL string
	// Client is how to connect, for TLS and the like; the zero value for the defaults.
	Client amqp.Config
	// Topics are the routing keys to read, schedr.Topics.Parcels among them for a federation's Parcels;
	// none to only publish.
	Topics []string
	// Queue is the durable queue to read them through (schedr.Topics.Reader), shared by a program's
	// copies. One made before may be bound to more: RabbitMQ can't say.
	Queue string
	// Prefetch is the most read and not handled yet, 100 for 0.
	Prefetch int
}

// Bus is a RabbitMQ bus. It connects as it is used, and again after its connection broke.
type Bus struct {
	config Config
	// callTimeout is callTimeout, a test's shorter.
	callTimeout time.Duration

	mu   sync.Mutex
	link *link
	// making is the connection being made, for whoever waits for one.
	making *making
	closed bool
}

type making struct {
	done chan struct{}
	link *link
	err  error
	// socket is its connection underneath, once there is one: closed, it stops the making.
	socket net.Conn
}

var _ bus.Bus = (*Bus)(nil)

// ErrClosed is a bus used after Close.
var ErrClosed = errors.New("rabbitmq: the bus is closed")

// ErrGone is something read on a connection that broke since: the broker gives it again.
var ErrGone = errors.New("rabbitmq: its connection broke: it is read again")

type link struct {
	connection *amqp.Connection
	// socket is the connection underneath. The client's writes heed no context: closing it ends one that
	// is stuck, the connection with it.
	socket net.Conn
	// publishing holds one token: one publish at a time, its confirms its own.
	publishing chan struct{}
	publisher  *amqp.Channel
	reader     *amqp.Channel
	deliveries <-chan amqp.Delivery
}

type handle struct {
	link *link
	tag  uint64
}

// New is a bus on Config's RabbitMQ.
func New(config Config) (*Bus, error) {
	if len(config.Topics) > 0 && config.Queue == "" {
		return nil, errors.New("rabbitmq: reading topics needs a Queue")
	}
	if config.Prefetch <= 0 {
		config.Prefetch = 100
	}
	if _, err := amqp.ParseURI(config.URL); err != nil {
		// Its own words may repeat the URL, the password in it.
		return nil, errors.New("rabbitmq: the URL isn't an amqp:// or amqps:// one")
	}
	return &Bus{config: config, callTimeout: callTimeout}, nil
}

// connected is the connection, made first if there is none. A context that ends stops the wait, not the
// making: the next call finds it made.
func (b *Bus) connected(ctx context.Context) (*link, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrClosed
	}
	if b.link != nil && !b.link.connection.IsClosed() {
		defer b.mu.Unlock()
		return b.link, nil
	}
	b.link = nil
	if b.making == nil {
		b.making = &making{done: make(chan struct{})}
		go b.make(b.making)
	}
	waited := b.making
	b.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-waited.done:
		return waited.link, waited.err
	}
}

func (b *Bus) make(making *making) {
	making.link, making.err = b.dial(making)
	b.mu.Lock()
	b.making = nil
	if b.closed && making.link != nil {
		making.link.socket.Close()
		making.link, making.err = nil, ErrClosed
	}
	b.link = making.link
	b.mu.Unlock()
	close(making.done)
}

func (b *Bus) dial(making *making) (*link, error) {
	client := b.config.Client
	dial := client.Dial
	if dial == nil {
		dial = amqp.DefaultDial(dialTimeout)
	}
	var limit *time.Timer
	client.Dial = func(network, address string) (net.Conn, error) {
		socket, err := dial(network, address)
		if err != nil {
			return nil, err
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.closed {
			socket.Close()
			return nil, ErrClosed
		}
		making.socket = socket
		limit = time.AfterFunc(b.callTimeout, func() { socket.Close() })
		return socket, nil
	}
	connection, err := amqp.DialConfig(b.config.URL, client)
	if limit != nil {
		defer limit.Stop()
	}
	if err != nil {
		return nil, fmt.Errorf("rabbitmq: connecting: %w", err)
	}
	made, err := b.open(connection, making.socket, func() { limit.Reset(b.callTimeout) })
	if err != nil {
		making.socket.Close()
		return nil, err
	}
	return made, nil
}

// open sets the connection up, calling next before each call to the broker.
func (b *Bus) open(connection *amqp.Connection, socket net.Conn, next func()) (*link, error) {
	made := &link{connection: connection, socket: socket, publishing: make(chan struct{}, 1)}
	failed := func(what string, err error) (*link, error) {
		return nil, fmt.Errorf("rabbitmq: %s: %w", what, err)
	}
	var err error
	next()
	if made.publisher, err = connection.Channel(); err != nil {
		return failed("a channel", err)
	}
	next()
	if err = made.publisher.Confirm(false); err != nil {
		return failed("publisher confirms", err)
	}
	next()
	if err = made.publisher.ExchangeDeclare(Exchange, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
		return failed("declaring the exchange `schedr`", err)
	}
	if len(b.config.Topics) == 0 {
		return made, nil
	}
	next()
	if made.reader, err = connection.Channel(); err != nil {
		return failed("a channel", err)
	}
	next()
	if err = made.reader.Qos(b.config.Prefetch, 0, false); err != nil {
		return failed("setting its prefetch", err)
	}
	next()
	if _, err = made.reader.QueueDeclare(b.config.Queue, true, false, false, false, nil); err != nil {
		return failed("declaring its queue", err)
	}
	for _, topic := range b.config.Topics {
		next()
		if err = made.reader.QueueBind(b.config.Queue, topic, Exchange, false, nil); err != nil {
			return failed("binding "+topic, err)
		}
	}
	next()
	if made.deliveries, err = made.reader.Consume(b.config.Queue, "", false, false, false, false, nil); err != nil {
		return failed("reading its queue", err)
	}
	return made, nil
}

// drop closes a connection that failed, so the next call makes another.
func (b *Bus) drop(failed *link) {
	b.mu.Lock()
	if b.link == failed {
		b.link = nil
	}
	b.mu.Unlock()
	failed.socket.Close()
}

// Publish puts each on the exchange, in order, kept on disk, confirmed by the broker. One that no
// queue is bound to take is accepted all the same: nobody reads that topic yet. A context that ends
// while the broker takes no more breaks the connection; the next call makes another.
func (b *Bus) Publish(ctx context.Context, envelopes ...*schedr.Envelope) error {
	link, err := b.connected(ctx)
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case link.publishing <- struct{}{}:
		defer func() { <-link.publishing }()
	}
	confirms, err := link.send(ctx, envelopes)
	if err != nil {
		b.drop(link)
		return err
	}
	for i, confirm := range confirms {
		kept, err := confirm.WaitContext(ctx)
		if err != nil {
			// The client keeps what it waits for as long as the connection: one that confirms nothing
			// is left.
			b.drop(link)
			return fmt.Errorf("rabbitmq: publishing on %s: %w", envelopes[i].Topic, err)
		}
		if !kept {
			return fmt.Errorf("rabbitmq: the broker refused what was published on %s", envelopes[i].Topic)
		}
	}
	return nil
}

func (l *link) send(ctx context.Context, envelopes []*schedr.Envelope) ([]*amqp.DeferredConfirmation, error) {
	defer context.AfterFunc(ctx, func() { l.socket.Close() })()
	confirms := make([]*amqp.DeferredConfirmation, 0, len(envelopes))
	for _, envelope := range envelopes {
		headers := amqp.Table{}
		for name, value := range envelope.Headers {
			headers[name] = value
		}
		confirm, err := l.publisher.PublishWithDeferredConfirmWithContext(ctx, Exchange, envelope.Topic, false, false,
			amqp.Publishing{
				Headers: headers, ContentType: "application/json", DeliveryMode: amqp.Persistent,
				Body: envelope.Payload,
			})
		if err != nil {
			return nil, fmt.Errorf("rabbitmq: publishing on %s: %w", envelope.Topic, err)
		}
		confirms = append(confirms, confirm)
	}
	return confirms, nil
}

// Read gives what the queue holds next.
func (b *Bus) Read(ctx context.Context, most int) ([]bus.Received, error) {
	if len(b.config.Topics) == 0 {
		return nil, errors.New("rabbitmq: this bus reads no topics")
	}
	if most <= 0 {
		return nil, nil
	}
	link, err := b.connected(ctx)
	if err != nil {
		return nil, err
	}
	var received []bus.Received
	take := func(delivery amqp.Delivery, ok bool) bool {
		if !ok {
			b.drop(link)
			return false
		}
		envelope := &schedr.Envelope{Topic: delivery.RoutingKey, Payload: delivery.Body, Headers: map[string]string{}}
		for name, value := range delivery.Headers {
			if text, ok := value.(string); ok && strings.HasPrefix(name, "schedr-") {
				envelope.Headers[name] = text
			}
		}
		received = append(received, bus.Received{Envelope: envelope, Handle: handle{link, delivery.DeliveryTag}})
		return true
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case delivery, ok := <-link.deliveries:
		if !take(delivery, ok) {
			return nil, errors.New("rabbitmq: the connection broke")
		}
	}
	for len(received) < most {
		select {
		case delivery, ok := <-link.deliveries:
			if !take(delivery, ok) {
				return received, nil
			}
			continue
		default:
		}
		break
	}
	return received, nil
}

// Done acknowledges each. [ErrGone] says some were read on a connection that broke since, as it does when
// the context ends while the broker takes no more: the broker gives those again.
func (b *Bus) Done(ctx context.Context, received ...bus.Received) error {
	var gone error
	for _, one := range received {
		handle, ok := one.Handle.(handle)
		if !ok {
			continue
		}
		if handle.link.connection.IsClosed() {
			gone = ErrGone
			continue
		}
		if err := handle.acknowledge(ctx); err != nil {
			b.drop(handle.link)
			gone = fmt.Errorf("%w (%w)", ErrGone, err)
		}
	}
	return gone
}

func (h handle) acknowledge(ctx context.Context) error {
	defer context.AfterFunc(ctx, func() { h.link.socket.Close() })()
	return h.link.reader.Ack(h.tag, false)
}

// Close leaves RabbitMQ for good; the queue stays, keeping what comes meanwhile. A broker that doesn't
// answer in 5 seconds is left without its answer.
func (b *Bus) Close() error {
	b.mu.Lock()
	b.closed = true
	closing := b.link
	b.link = nil
	if b.making != nil && b.making.socket != nil {
		b.making.socket.Close()
	}
	b.mu.Unlock()
	if closing == nil {
		return nil
	}
	defer time.AfterFunc(closeTimeout, func() { closing.socket.Close() }).Stop()
	err := closing.connection.Close()
	if errors.Is(err, amqp.ErrClosed) {
		return nil
	}
	return err
}
