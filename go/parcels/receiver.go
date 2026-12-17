package parcels

import (
	"context"
	"errors"
	"fmt"
	"time"

	schedr "github.com/ptutak/schedr/go"
)

// The reasons a hint carries, why a Parcel isn't here.
const (
	// NoDepot: no such depot here.
	NoDepot = "no_depot"
	// SenderNotAccepted: the depot takes nothing from this sender.
	SenderNotAccepted = "sender_not_accepted"
	// NothingToAnswer: a reply to a Parcel not kept here.
	NothingToAnswer = "nothing_to_answer"
	// NotItsAddressee: a reply from another deployment than the answered Parcel went to.
	NotItsAddressee = "not_its_addressee"
	// Unknown: a probe of a Parcel not here.
	Unknown = "unknown"
	// TooFar: its deadline is further than this side remembers a Parcel.
	TooFar = "too_far"
	// TooLate: its deadline passed so long ago that this side may have had it and forgotten.
	TooLate = "too_late"
)

// Why a Parcel expired.
const (
	// Aged: nobody read it in time.
	Aged = "aged"
	// Returned: it was taken and given back too many times.
	Returned = "returned"
)

// ErrNotKept is a Parcel not kept here: never taken, or forgotten.
var ErrNotKept = errors.New("parcels: no such Parcel is kept here")

// Key names a Parcel received: an ID is its sender's, another may use the same.
type Key struct {
	From schedr.Address
	ID   string
}

// Received is a Parcel taken and what came of it.
type Received struct {
	// Item is the Parcel, a *schedr.Parcel or a *schedr.Reply; its data gone once it is done.
	Item schedr.Item
	// From is its sender, proven.
	From schedr.Address
	// At is when it was taken.
	At time.Time
	// KeepUntil is when its sender can ask about it no more.
	KeepUntil time.Time
	// State is delivered, then read, expired or refused.
	State schedr.State
	// Reason is why it expired or was refused.
	Reason string
}

// ReceivedStore keeps the Parcels received, by key. Its methods may be called at once from several
// goroutines, and from several processes if they share it. What it is given and what it gives are the
// caller's to change afterwards: it keeps its own.
type ReceivedStore interface {
	// Add keeps received unless one of the key is kept; it gives the one kept, and whether it is
	// received, added now.
	Add(ctx context.Context, key Key, received *Received) (kept *Received, added bool, err error)
	// Get is the one of the key, nil when there is none.
	Get(ctx context.Context, key Key) (*Received, error)
	// Update gives change the one of the key and keeps what it made of it, no other change of it in
	// between; false without calling it when there is none.
	Update(ctx context.Context, key Key, change func(*Received)) (bool, error)
	// Forget drops those done, their state final, whose KeepUntil is before the time, and says how
	// many.
	Forget(ctx context.Context, before time.Time) (int, error)
}

// Receiver takes the Parcels for one sender name of its federation: each once, every repeat and probe
// answered with its state.
type Receiver struct {
	// Name is the sender name it receives for, the `Sender` of its address. What is for another name of
	// the federation is another deployment's: not taken, not answered.
	Name  string
	Store ReceivedStore
	// Sent is where the Parcels sent under Name are kept ([Sender.Store]): a reply is taken only for one
	// of them, from the deployment it went to. Nil takes no reply.
	Sent SentStore
	// Accept says whether a new Parcel, or a reply to one sent, is taken: empty to take it, else the
	// hint's reason, such as [NoDepot] or [SenderNotAccepted]. Its sender tries again until its deadline,
	// as another deployment of the name may take it. To turn one down for good, take it and
	// [Receiver.Refuse] it. Nil takes every one, whoever of the reader's peers sent it.
	Accept func(ctx context.Context, opened *schedr.OpenedItem) (notHere string, err error)
	// LongestWait is how far ahead a new Parcel's deadline may be, 7 days for 0: it bounds how long
	// this side remembers one.
	LongestWait time.Duration
	// Skew is the margin for two clocks that differ, an hour for 0.
	Skew time.Duration
	// MaxData is the most bytes of a Parcel's data, schedr.MaxDataSize for 0.
	MaxData int
}

// Taken is what came of an item read.
type Taken struct {
	// Key names its Parcel.
	Key Key
	// New says it is a Parcel taken now, to be handled; a repeat, a probe or one not taken isn't.
	New bool
	// State is where it stands here; empty for one not here. Delivered and not New is one taken
	// before and not settled yet, by a program that ended meanwhile perhaps: its store has it.
	State schedr.State
	// Receipt is what to publish for its sender, on the bus it came on, signed with the receiver's Name;
	// nil for nothing to say.
	Receipt *schedr.Receipt
}

// Take takes an item read on this federation's Parcel topic: a Parcel or a reply, kept once; or a
// probe. The receipt it gives goes back whether the item is new or not. An item schedr wouldn't take
// (its ID no UUID, its data too large) is an error: drop it, as a deployment does.
//
// A program that ends between Take and settling the Parcel isn't told again that it is New: its repeat
// or probe says [Taken.State] is delivered still.
func (r *Receiver) Take(ctx context.Context, opened *schedr.OpenedItem, now time.Time) (Taken, error) {
	taken := Taken{Key: Key{From: opened.From, ID: opened.Item.About()}}
	if r.Name == "" {
		return taken, errors.New("parcels: a Receiver needs the sender Name it receives for")
	}
	var deadline time.Time
	switch item := opened.Item.(type) {
	case *schedr.Parcel:
		deadline = item.Deadline
	case *schedr.Reply:
		deadline = item.Deadline
	case *schedr.Probe:
	default:
		return taken, fmt.Errorf("parcels: a %s is its sender's to take (Sender.Receive)", item.Kind())
	}
	if opened.Item.To().Sender != r.Name {
		return taken, nil
	}
	if err := unannotated(opened.Item).Validate(r.MaxData); err != nil {
		return taken, err
	}
	kept, err := r.Store.Get(ctx, taken.Key)
	if err != nil {
		return taken, err
	}
	if kept != nil {
		taken.State = kept.State
		taken.Receipt = r.receipt(opened, kept.State, kept.Reason, now)
		return taken, nil
	}
	notHere := Unknown
	if opened.Item.Kind() != schedr.KindProbe {
		if notHere, err = r.refuses(ctx, opened, deadline, now); err != nil {
			return taken, err
		}
	}
	if notHere != "" {
		taken.Receipt = r.hint(opened, notHere, now)
		return taken, nil
	}
	kept, taken.New, err = r.Store.Add(ctx, taken.Key, &Received{
		Item: opened.Item, From: opened.From, At: now, KeepUntil: deadline.Add(r.skew()),
		State: schedr.StateDelivered,
	})
	if err != nil {
		return Taken{Key: taken.Key}, err
	}
	taken.State = kept.State
	taken.Receipt = r.receipt(opened, kept.State, kept.Reason, now)
	return taken, nil
}

func (r *Receiver) refuses(ctx context.Context, opened *schedr.OpenedItem, deadline, now time.Time) (string, error) {
	longest := r.LongestWait
	if longest <= 0 {
		longest = 7 * 24 * time.Hour
	}
	if deadline.After(now.Add(longest + r.skew())) {
		return TooFar, nil
	}
	// One read and forgotten, published again by whoever kept a copy: its signature still holds.
	if now.After(deadline.Add(r.skew())) {
		return TooLate, nil
	}
	if reply, ok := opened.Item.(*schedr.Reply); ok {
		if notHere, err := r.answers(ctx, reply, opened.From); notHere != "" || err != nil {
			return notHere, err
		}
	}
	if r.Accept == nil {
		return "", nil
	}
	return r.Accept(ctx, opened)
}

// answers says why a reply answers nothing sent from here.
func (r *Receiver) answers(ctx context.Context, reply *schedr.Reply, from schedr.Address) (string, error) {
	if r.Sent == nil {
		return NothingToAnswer, nil
	}
	sent, err := r.Sent.Get(ctx, reply.InReplyTo)
	switch {
	case err != nil:
		return "", err
	case sent == nil, sent.From != r.Name:
		return NothingToAnswer, nil
	case sent.Item.To() != from:
		return NotItsAddressee, nil
	}
	return "", nil
}

func (r *Receiver) skew() time.Duration {
	if r.Skew <= 0 {
		return time.Hour
	}
	return r.Skew
}

func (r *Receiver) receipt(opened *schedr.OpenedItem, state schedr.State, reason string, now time.Time) *schedr.Receipt {
	return schedr.Outcome{Said: schedr.Said(state), Reason: reason}.Receipt(opened.Item.About(), opened.From, now)
}

func (r *Receiver) hint(opened *schedr.OpenedItem, reason string, now time.Time) *schedr.Receipt {
	return schedr.Outcome{Said: schedr.SaidNotHere, Reason: reason}.Receipt(opened.Item.About(), opened.From, now)
}

// Read says the Parcel was handled; the receipt it gives goes back to its sender. A Parcel already
// done stays as it was, its receipt saying so.
func (r *Receiver) Read(ctx context.Context, key Key, now time.Time) (*schedr.Receipt, error) {
	return r.settle(ctx, key, schedr.StateRead, "", now)
}

// Refuse turns the Parcel down, saying why (printable, schedr.MaxReasonLength characters at most):
// its sender is told, and sends it no more.
func (r *Receiver) Refuse(ctx context.Context, key Key, reason string, now time.Time) (*schedr.Receipt, error) {
	if err := schedr.CheckReason(reason); err != nil {
		return nil, err
	}
	if reason == "" {
		return nil, errors.New("parcels: say why the Parcel is refused")
	}
	return r.settle(ctx, key, schedr.StateRefused, reason, now)
}

// Expire gives the Parcel up: nobody took it in time ([Aged]), or too often in vain ([Returned]).
func (r *Receiver) Expire(ctx context.Context, key Key, reason string, now time.Time) (*schedr.Receipt, error) {
	if reason != Aged && reason != Returned {
		return nil, fmt.Errorf("parcels: a Parcel expires %q or %q, not %q", Aged, Returned, reason)
	}
	return r.settle(ctx, key, schedr.StateExpired, reason, now)
}

func (r *Receiver) settle(ctx context.Context, key Key, state schedr.State, reason string, now time.Time) (*schedr.Receipt, error) {
	var outcome schedr.Outcome
	found, err := r.Store.Update(ctx, key, func(kept *Received) {
		if !kept.State.Final() {
			kept.State, kept.Reason = state, reason
			kept.Item = withoutData(kept.Item)
		}
		outcome = schedr.Outcome{Said: schedr.Said(kept.State), Reason: kept.Reason}
	})
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotKept
	}
	return outcome.Receipt(key.ID, key.From, now), nil
}

// unannotated is an item without its annotations, which decide nothing here: the sender's limits on them
// may be a newer schedr's.
func unannotated(item schedr.Item) schedr.Item {
	switch item := item.(type) {
	case *schedr.Parcel:
		copied := *item
		copied.Annotations = nil
		return &copied
	case *schedr.Reply:
		copied := *item
		copied.Annotations = nil
		return &copied
	}
	return item
}

func (r *Received) clone() *Received {
	copied := *r
	copied.Item = cloned(r.Item)
	return &copied
}

// withoutData is what is remembered of a Parcel done.
func withoutData(item schedr.Item) schedr.Item {
	switch item := item.(type) {
	case *schedr.Parcel:
		copied := *item
		copied.Data, copied.Annotations = nil, nil
		return &copied
	case *schedr.Reply:
		copied := *item
		copied.Data, copied.Annotations = nil, nil
		return &copied
	}
	return item
}

// Forget drops the Parcels done that their senders can ask about no more, and says how many. Call it
// now and then: one forgotten earlier would be taken again as new.
func (r *Receiver) Forget(ctx context.Context, now time.Time) (int, error) {
	return r.Store.Forget(ctx, now)
}
