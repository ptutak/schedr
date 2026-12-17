package rabbitmq

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	schedr "github.com/ptutak/schedr/go"
)

// A context that ends is heard while a connection is being made, and so is Close.
func TestAConnectionThatStallsKeepsNobodyWaiting(t *testing.T) {
	let := make(chan struct{})
	stalled := amqp.Config{Dial: func(string, string) (net.Conn, error) {
		<-let
		return nil, errors.New("let go")
	}}
	b, err := New(Config{URL: "amqp://localhost", Client: stalled, Topics: []string{"a"}, Queue: "q"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	for what, call := range map[string]func() error{
		"Read":    func() error { _, err := b.Read(ctx, 1); return err },
		"Publish": func() error { return b.Publish(ctx) },
	} {
		said := make(chan error, 1)
		go func() { said <- call() }()
		select {
		case err := <-said:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s: got %v", what, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s waits on", what)
		}
	}
	if err := b.Close(); err != nil {
		t.Error(err)
	}
	close(let)
	if _, err := b.Read(context.Background(), 1); !errors.Is(err, ErrClosed) {
		t.Errorf("after Close: got %v", err)
	}
}

func TestAURLThatIsntOneIsntRepeated(t *testing.T) {
	_, err := New(Config{URL: "http://me:hunter22@host"})
	if err == nil || strings.Contains(err.Error(), "hunter22") {
		t.Errorf("got %v", err)
	}
	if _, err := New(Config{URL: "amqp://localhost", Topics: []string{"a"}}); err == nil {
		t.Error("topics read through no queue")
	}
}

// A broker that shakes hands and then answers nothing more is left after a while, for another try.
func TestASetupNotAnsweredIsTriedAgain(t *testing.T) {
	var dials atomic.Int32
	mute := amqp.Config{Heartbeat: -1, Dial: func(string, string) (net.Conn, error) {
		dials.Add(1)
		ours, theirs := net.Pipe()
		go shakeHands(theirs, nil)
		return ours, nil
	}}
	b, err := New(Config{URL: "amqp://localhost", Client: mute})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	b.callTimeout = 300 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for range 2 {
		if err := b.Publish(ctx); err == nil || ctx.Err() != nil || !strings.Contains(err.Error(), "a channel") {
			t.Fatalf("got %v", err)
		}
	}
	if dials.Load() != 2 {
		t.Errorf("%d connections", dials.Load())
	}
}

// A broker that takes what is published and confirms none of it is left for another connection.
func TestABrokerThatConfirmsNothingIsLeft(t *testing.T) {
	var dials atomic.Int32
	client := amqp.Config{Heartbeat: -1, Dial: func(string, string) (net.Conn, error) {
		dials.Add(1)
		ours, theirs := net.Pipe()
		go shakeHands(theirs, [][]byte{
			{0, 20, 0, 11, 0, 0, 0, 0}, // the channel opened,
			{0, 85, 0, 11},             // its confirms on,
			{0, 40, 0, 11},             // the exchange declared.
		})
		return ours, nil
	}}
	b, err := New(Config{URL: "amqp://localhost", Client: client})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		err := b.Publish(ctx, &schedr.Envelope{Topic: "a", Payload: []byte("{}")})
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "publishing on a") {
			t.Fatalf("got %v", err)
		}
	}
	if dials.Load() != 2 {
		t.Errorf("%d connections", dials.Load())
	}
}

// shakeHands is a broker's side of AMQP 0.9.1's opening, then each answer to a call on channel 1, then
// silence.
func shakeHands(conn net.Conn, answers [][]byte) {
	frame := func(channel byte, payload []byte) {
		head := []byte{1, 0, channel, 0, 0, 0, byte(len(payload))}
		conn.Write(append(append(head, payload...), 0xCE))
	}
	// The header of the protocol, then frames.
	if _, err := io.ReadFull(conn, make([]byte, 8)); err != nil {
		return
	}
	// Start: version 0.9, no properties, PLAIN, en_US.
	frame(0, append([]byte{0, 10, 0, 10, 0, 9, 0, 0, 0, 0, 0, 0, 0, 5}, "PLAIN\x00\x00\x00\x05en_US"...))
	for {
		head := make([]byte, 7)
		if _, err := io.ReadFull(conn, head); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(head[3:])+1)
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		if head[0] != 1 {
			continue
		}
		switch method := binary.BigEndian.Uint32(body); {
		case method == 10<<16|11:
			// Start-ok. Tune: channels, frame size, no heartbeat.
			frame(0, []byte{0, 10, 0, 30, 0, 10, 0, 2, 0, 0, 0, 0})
		case method == 10<<16|40:
			// Open.
			frame(0, []byte{0, 10, 0, 41, 0})
		case head[2] == 1 && len(answers) > 0:
			frame(1, answers[0])
			answers = answers[1:]
		}
	}
}
