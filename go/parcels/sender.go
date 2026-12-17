package parcels

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	schedr "github.com/ptutak/schedr/go"
)

// ErrOther is a Parcel sent again under its ID with other content: nothing is sent.
var ErrOther = errors.New("parcels: another Parcel was sent under this ID")

// Sent is a Parcel sent and what came back about it.
type Sent struct {
	// Item is the Parcel, a *schedr.Parcel or a *schedr.Reply.
	Item schedr.Item
	// From is the sender name it goes out under.
	From string
	// Awaits is the receipt that ends its repeats.
	Awaits schedr.Awaits
	// State is where it stands, as its receipts say.
	State schedr.State
	// Reason is why it expired or was refused.
	Reason string
	// Carried says every bus took it: it goes out whole until then.
	Carried bool
	// Tries counts its repeats given out.
	Tries int
	// NextTry is when it goes out again; zero once it needn't.
	NextTry time.Time
	// Receipts are those and the hints that came, each word of each deployment and DAG once, a
	// hint's latest.
	Receipts []KeptReceipt
}

// KeptReceipt is a receipt or a hint as it came.
type KeptReceipt struct {
	Said   schedr.Said
	Reason string
	DAG    string
	// Postman is the postman that said it.
	Postman string
	At      time.Time
}

// Deadline is when its repeats stop.
func (s *Sent) Deadline() time.Time {
	switch item := s.Item.(type) {
	case *schedr.Parcel:
		return item.Deadline
	case *schedr.Reply:
		return item.Deadline
	}
	return time.Time{}
}

// Waiting says whether the receipt it waits for may still come: once it came, or the deadline
// passed, nothing more is learnt by waiting.
func (s *Sent) Waiting(now time.Time) bool {
	return !s.Awaits.MetBy(s.State) && now.Before(s.Deadline())
}

// SentStore keeps the Parcels sent, by ID. Its methods may be called at once from several
// goroutines, and from several processes if they share it. What it is given and what it gives are the
// caller's to change afterwards: it keeps its own.
type SentStore interface {
	// Add keeps sent unless one of its ID is kept: that one is given then, untouched.
	Add(ctx context.Context, sent *Sent) (kept *Sent, err error)
	// Get is the Parcel of the ID, nil when there is none.
	Get(ctx context.Context, id string) (*Sent, error)
	// Update gives change the Parcel of the ID and keeps what it made of it, no other change of it
	// in between; false without calling it when there is none.
	Update(ctx context.Context, id string, change func(*Sent)) (bool, error)
	// Due is at most `most` Parcels whose NextTry is set and not after now, the earliest first.
	Due(ctx context.Context, now time.Time, most int) ([]*Sent, error)
	// Forget drops the Parcels whose deadline is before the time, and says how many.
	Forget(ctx context.Context, before time.Time) (int, error)
}

// Sender sends Parcels: gives out each one's repeats and takes its receipts.
type Sender struct {
	Store SentStore
	// First is the wait before the first repeat, doubled for each until Most: 10 s and 5 min for 0.
	First, Most time.Duration
	// MaxData is the most bytes of a Parcel's data, schedr.MaxDataSize for 0.
	MaxData int
}

// Outgoing is an item to publish now, for its federation's Parcel topic, on every bus.
type Outgoing struct {
	// From is the sender name to sign it with.
	From string
	Item schedr.Item
}

// Send takes a Parcel or a reply to send, due at once. Sent again as it was, it is the Parcel
// already sent, given back with where it stands; with other content, [ErrOther].
func (s *Sender) Send(ctx context.Context, from string, item schedr.Item, awaits schedr.Awaits, now time.Time) (*Sent, error) {
	switch item.(type) {
	case *schedr.Parcel, *schedr.Reply:
	default:
		return nil, fmt.Errorf("parcels: a %s isn't sent so: a Parcel or a reply is", item.Kind())
	}
	if err := (schedr.Address{Federation: item.To().Federation, Sender: from}).Validate(); err != nil {
		return nil, fmt.Errorf("parcels: the sender %q isn't a name: %w", from, err)
	}
	if awaits != schedr.AwaitsDelivered && awaits != schedr.AwaitsRead {
		return nil, fmt.Errorf("parcels: a Parcel awaits %q or %q, not %q", schedr.AwaitsDelivered,
			schedr.AwaitsRead, awaits)
	}
	if err := item.Validate(s.MaxData); err != nil {
		return nil, err
	}
	sent := &Sent{Item: item, From: from, Awaits: awaits, State: schedr.StateSending, NextTry: now}
	if !now.Before(sent.Deadline()) {
		return nil, errors.New("parcels: its deadline has passed")
	}
	kept, err := s.Store.Add(ctx, sent)
	if err != nil {
		return nil, err
	}
	same, err := sameParcel(kept, sent)
	if err != nil {
		return nil, err
	}
	if !same {
		return nil, ErrOther
	}
	return kept, nil
}

// sameParcel says whether two are one Parcel sent twice: alike but for the deadline, which a later
// send counts from a later time.
func sameParcel(one, other *Sent) (bool, error) {
	if one.From != other.From || one.Awaits != other.Awaits || one.Item.Kind() != other.Item.Kind() {
		return false, nil
	}
	a, err := content(one.Item)
	if err != nil {
		return false, err
	}
	b, err := content(other.Item)
	return reflect.DeepEqual(a, b), err
}

// content is what an item says but its deadline, its data read: an object's fields in another order are
// the same data.
func content(item schedr.Item) (any, error) {
	written, err := schedr.MarshalItem(undated(item))
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(written))
	// Numbers as they are written: two large ones must not round to one.
	decoder.UseNumber()
	var read any
	return read, decoder.Decode(&read)
}

func undated(item schedr.Item) schedr.Item {
	switch item := item.(type) {
	case *schedr.Parcel:
		copied := *item
		copied.Deadline = time.Time{}
		return &copied
	case *schedr.Reply:
		copied := *item
		copied.Deadline = time.Time{}
		return &copied
	}
	return item
}

// Due is at most `most` items to publish now, the earliest due first, each then due again after its
// wait: whole until every bus took it ([Sender.Carried]) and it was delivered, a probe after. One
// past its deadline is given no more.
func (s *Sender) Due(ctx context.Context, now time.Time, most int) ([]Outgoing, error) {
	due, err := s.Store.Due(ctx, now, most)
	if err != nil {
		return nil, err
	}
	var out []Outgoing
	for _, sent := range due {
		var given schedr.Item
		_, err := s.Store.Update(ctx, sent.Item.About(), func(sent *Sent) {
			// Another copy of this program gave it meanwhile, or its receipt came.
			if sent.NextTry.IsZero() || sent.NextTry.After(now) {
				return
			}
			if !now.Before(sent.Deadline()) {
				sent.NextTry = time.Time{}
				return
			}
			given = cloned(sent.Item)
			if sent.Carried && sent.State != schedr.StateSending {
				given = &schedr.Probe{
					ID: sent.Item.About(), Addressee: sent.Item.To(), Deadline: sent.Deadline(),
				}
			}
			sent.NextTry = now.Add(s.wait(sent.Tries))
			sent.Tries++
		})
		if err != nil {
			return out, err
		}
		if given != nil {
			out = append(out, Outgoing{From: sent.From, Item: given})
		}
	}
	return out, nil
}

func (s *Sender) wait(tries int) time.Duration {
	wait, most := s.First, s.Most
	if wait <= 0 {
		wait = 10 * time.Second
	}
	if most <= 0 {
		most = 5 * time.Minute
	}
	for range tries {
		if wait >= most {
			break
		}
		wait *= 2
	}
	return min(wait, most)
}

// Carried says every bus took the whole Parcel of the ID, as published: until then it goes out
// whole, as one bus may have missed it however soon another brought it there.
func (s *Sender) Carried(ctx context.Context, id string) error {
	_, err := s.Store.Update(ctx, id, func(sent *Sent) {
		sent.Carried = true
		sent.stopIfDone()
	})
	return err
}

func (s *Sent) stopIfDone() {
	if s.Carried && s.Awaits.MetBy(s.State) {
		s.NextTry = time.Time{}
	}
}

// Receive takes a receipt read on this federation's Parcel topic and gives its Parcel as it then
// stands: nil for one about no Parcel sent here, or not from the deployment it went to, which may be
// about another deployment's of the same name, or a lie. A receipt schedr wouldn't take (a reason that
// isn't printable, say) is an error: drop it, its repeat tells again.
func (s *Sender) Receive(ctx context.Context, opened *schedr.OpenedItem) (*Sent, error) {
	receipt, ok := opened.Item.(*schedr.Receipt)
	if !ok {
		return nil, fmt.Errorf("parcels: a %s isn't a receipt", opened.Item.Kind())
	}
	if err := receipt.Validate(0); err != nil {
		return nil, err
	}
	var now *Sent
	_, err := s.Store.Update(ctx, receipt.ParcelID, func(sent *Sent) {
		if sent.Item.To() != opened.From || sent.From != receipt.Addressee.Sender {
			return
		}
		if sent.keep(receipt, opened.Postman) {
			if to, ok := receipt.Said.State(); ok && receipt.DAG == "" {
				if next := sent.State.Next(to); next != sent.State {
					sent.State, sent.Reason = next, receipt.Reason
				}
			}
			sent.stopIfDone()
		}
		now = sent.clone()
	})
	if err != nil {
		return nil, err
	}
	return now, nil
}

// keep records a receipt once per word and DAG, a hint once per postman, its latest; false for one
// recorded before.
func (s *Sent) keep(receipt *schedr.Receipt, postman string) bool {
	kept := KeptReceipt{receipt.Said, receipt.Reason, receipt.DAG, postman, receipt.At}
	_, state := receipt.Said.State()
	for i, one := range s.Receipts {
		if one.Said != receipt.Said {
			continue
		}
		if state && one.DAG == receipt.DAG {
			return false
		}
		if !state && one.Postman == postman {
			s.Receipts[i] = kept
			return true
		}
	}
	s.Receipts = append(s.Receipts, kept)
	return true
}

func (s *Sent) clone() *Sent {
	copied := *s
	copied.Item = cloned(s.Item)
	copied.Receipts = slices.Clone(s.Receipts)
	return &copied
}

// cloned is a copy of a Parcel or a reply, nothing shared with it.
func cloned(item schedr.Item) schedr.Item {
	switch item := item.(type) {
	case *schedr.Parcel:
		copied := *item
		copied.Data, copied.Annotations = slices.Clone(item.Data), maps.Clone(item.Annotations)
		return &copied
	case *schedr.Reply:
		copied := *item
		copied.Data, copied.Annotations = slices.Clone(item.Data), maps.Clone(item.Annotations)
		return &copied
	}
	return item
}

// Forget drops the Parcels whose deadline passed before the time, and says how many: their receipts
// with them, so not before the program read what it needs of them.
func (s *Sender) Forget(ctx context.Context, before time.Time) (int, error) {
	return s.Store.Forget(ctx, before)
}
