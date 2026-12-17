// Package bus is what a program needs of a bus to carry schedr's envelopes, whichever it is:
// package kafka and package rabbitmq each have one, reaching the topics and the exchange
// schedr-postman uses, the headers as they are.
package bus

import (
	"context"

	schedr "github.com/ptutak/schedr/go"
)

// Bus publishes envelopes and reads them. Reading is at least once: what was read and not said to be
// done is read again after a restart, so drop what was handled by its ID.
type Bus interface {
	// Publish puts each on its topic and returns once the broker has them all. An error names the
	// first that failed; any of them may be there all the same.
	Publish(ctx context.Context, envelopes ...*schedr.Envelope) error
	// Read waits for something to read, or for ctx to end, and gives at most `most`.
	Read(ctx context.Context, most int) ([]Received, error)
	// Done says these were handled: they are not read again.
	Done(ctx context.Context, received ...Received) error
	// Close leaves the bus.
	Close() error
}

// Received is one envelope read.
type Received struct {
	// Envelope is what came, its topic where it was read.
	Envelope *schedr.Envelope
	// Handle is the bus's own, for Done.
	Handle any
}
