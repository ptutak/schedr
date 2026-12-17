package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ptutak/schedr/go/bus"
)

// A context that ends is heard while another commit waits for the broker.
func TestAWaitForAnotherCommitHeedsItsContext(t *testing.T) {
	b, err := New(Config{Brokers: []string{"127.0.0.1:1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	b.starts[partition{"t", 0}] = 3
	if err := turn(context.Background(), b.committing); err != nil {
		t.Fatal(err)
	}
	defer done(b.committing)
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	at := partition{"t", 0}
	one := bus.Received{Handle: handle{at, 3, &offsets{}}}
	if err := b.commitStarts(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("a start: got %v", err)
	}
	clear(b.starts)
	if err := b.Done(ended, one); !errors.Is(err, context.Canceled) {
		t.Errorf("Done: got %v", err)
	}
	if err := b.commitStarts(ended); err != nil {
		t.Errorf("nothing to commit, yet: %v", err)
	}
}

// A partition isn't given away while a commit is on its way: after, what was read of it commits nothing.
func TestAPartitionIsGivenAwayBetweenCommits(t *testing.T) {
	b, err := New(Config{Brokers: []string{"127.0.0.1:1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	at, state := partition{"t", 0}, &offsets{open: map[int64]struct{}{0: {}, 1: {}}, next: 2}
	b.open[at] = state
	old := bus.Received{Handle: handle{at, 0, state}}
	if err := turn(context.Background(), b.committing); err != nil {
		t.Fatal(err)
	}
	given := make(chan struct{})
	go func() {
		b.gone(context.Background(), nil, map[string][]int32{"t": {0}})
		close(given)
	}()
	select {
	case <-given:
		t.Error("given away during a commit")
	case <-time.After(50 * time.Millisecond):
	}
	done(b.committing)
	<-given
	// Its new time here isn't the old one's: no broker is there, so a commit would fail.
	b.open[at] = &offsets{open: map[int64]struct{}{5: {}}, next: 6}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := b.Done(ctx, old); err != nil {
		t.Errorf("an old handle: %v", err)
	}
}

// What was read before its start could be committed stays, and is handed over once it is.
func TestWhatIsReadWaitsForItsStart(t *testing.T) {
	b, err := New(Config{Brokers: []string{"127.0.0.1:1"}, Topics: []string{"t"}, Group: "g"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	at, state := partition{"t", 0}, &offsets{open: map[int64]struct{}{0: {}}, next: 1}
	b.open[at], b.starts[at] = state, 0
	gone := handle{partition{"t", 1}, 0, &offsets{}}
	b.waiting = []bus.Received{{Handle: gone}, {Handle: handle{at, 0, state}}}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if received, err := b.Read(ctx, 10); err == nil || received != nil {
		t.Errorf("handed over with its start not committed: %v, %v", received, err)
	}
	clear(b.starts)
	received, err := b.Read(context.Background(), 10)
	if err != nil || len(received) != 1 || received[0].Handle.(handle).partition != at {
		t.Errorf("got %v, %v", received, err)
	}
}
