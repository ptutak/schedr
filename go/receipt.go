package schedr

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Said is a receipt's word: a state the Parcel came to, or a hint why it wasn't stored. A newer
// schedr may say others: keep one as a hint, never as a state.
type Said string

// The words this package knows.
const (
	// SaidDelivered: a depot stored it.
	SaidDelivered Said = "delivered"
	// SaidPartlyRead: some of the DAGs reading the depot read it, not all.
	SaidPartlyRead Said = "partly_read"
	// SaidPartlyReadFinal: as partly_read, and it will never be read by all.
	SaidPartlyReadFinal Said = "partly_read_final"
	// SaidRead: its depot's read rule was met.
	SaidRead Said = "read"
	// SaidExpired: nobody read it in time.
	SaidExpired Said = "expired"
	// SaidRefused: a run refused it and nobody read it; the reason says why.
	SaidRefused Said = "refused"
	// SaidNotHere is a hint: no such depot here, the sender not accepted, or the answered Parcel
	// no longer kept.
	SaidNotHere Said = "not_here"
	// SaidFull is a hint: the depot holds all it may of this sender's.
	SaidFull Said = "full"
)

// State is the state the word says, and whether it says one: a hint, or a word not known here, says
// none, and ends no wait.
func (s Said) State() (State, bool) {
	state := State(s)
	if rank, ok := ranks[state]; !ok || rank == 0 {
		return "", false
	}
	return state, true
}

func (s Said) ofACopy() bool { return s == SaidRead || s == SaidExpired || s == SaidRefused }

// hints says whether it is a hint schedr gives.
func (s Said) hints() bool { return s == SaidNotHere || s == SaidFull }

func (s Said) validate() error {
	if len(s) == 0 || len(s) > 64 || strings.ContainsFunc(string(s), func(c rune) bool {
		return c != '_' && (c < 'a' || c > 'z')
	}) {
		return fmt.Errorf("schedr: %q isn't a receipt's word: 1 to 64 lowercase letters and `_`", string(s))
	}
	return nil
}

// State is where a sent Parcel stands, as its receipts say. It only moves forward ([State.Next]).
type State string

// A sent Parcel's states.
const (
	StateSending         State = "sending"
	StateDelivered       State = "delivered"
	StatePartlyRead      State = "partly_read"
	StatePartlyReadFinal State = "partly_read_final"
	StateRead            State = "read"
	StateExpired         State = "expired"
	StateRefused         State = "refused"
)

var ranks = map[State]int{StateSending: 0, StateDelivered: 1, StatePartlyRead: 2, StatePartlyReadFinal: 3,
	StateRead: 4, StateExpired: 5, StateRefused: 6}

// Final says whether nothing moves it any more.
func (s State) Final() bool { return ranks[s] > ranks[StatePartlyRead] }

// Next is the state after a receipt for the Parcel itself (one naming no DAG) says to: never back, a
// final state as it is, and one partly read never expired or refused. An expired or a refused Parcel
// was delivered too, whether a receipt said so or not.
func (s State) Next(to State) State {
	if s.Final() || ranks[to] <= ranks[s] {
		return s
	}
	if s == StatePartlyRead && (to == StateExpired || to == StateRefused) {
		return s
	}
	return to
}

// Awaits is the receipt a sender waits for.
type Awaits string

// What a sender may wait for.
const (
	AwaitsDelivered Awaits = "delivered"
	AwaitsRead      Awaits = "read"
)

// MetBy says whether a Parcel in this state needs no more repeats: past sending for
// [AwaitsDelivered], final for [AwaitsRead].
func (a Awaits) MetBy(state State) bool {
	if a == AwaitsRead {
		return state.Final()
	}
	return ranks[state] > 0
}

// Answer is what one deployment says of a Parcel delivered to it: its state there, or a hint, and
// each DAG's copy that is done.
type Answer struct {
	Said   Said
	Reason string
	Copies []CopyAnswer
}

// CopyAnswer is a DAG's copy that is done: read, expired or refused, and why.
type CopyAnswer struct {
	DAG    string
	Said   Said
	Reason string
}

// Outcome is one receipt to send back: its word, its reason and the DAG whose copy it is about.
type Outcome struct {
	Said   Said
	Reason string
	DAG    string
}

// Receipt is the outcome as a receipt for the Parcel's sender, said at that time.
func (o Outcome) Receipt(parcelID string, sender Address, at time.Time) *Receipt {
	return &Receipt{
		ParcelID: parcelID, Addressee: sender, Said: o.Said, Reason: o.Reason, DAG: o.DAG, At: at,
	}
}

// Merge is what the answers of the deployments sharing a name come to, as their postman sends it
// back: every state any of them gave, once; every copy done, once per DAG and word; else a full hint
// if any gave one; else the first not here. Nothing said is nothing to send.
func Merge(answers []Answer) []Outcome {
	var merged []Outcome
	add := func(outcome Outcome) {
		if !slices.ContainsFunc(merged, func(o Outcome) bool {
			return o.Said == outcome.Said && o.DAG == outcome.DAG
		}) {
			merged = append(merged, outcome)
		}
	}
	for _, answer := range answers {
		if _, ok := answer.Said.State(); ok && answer.saysRefused() {
			add(Outcome{Said: answer.Said, Reason: answer.Reason})
		}
	}
	for _, answer := range answers {
		for _, copied := range answer.Copies {
			add(Outcome{Said: copied.Said, Reason: copied.Reason, DAG: copied.DAG})
		}
	}
	if len(merged) > 0 {
		return merged
	}
	for _, hint := range []Said{SaidFull, SaidNotHere} {
		for _, answer := range answers {
			if answer.Said == hint {
				if hint == SaidFull {
					return []Outcome{{Said: hint}}
				}
				return []Outcome{{Said: hint, Reason: answer.Reason}}
			}
		}
	}
	return nil
}

// saysRefused tells a refused Parcel, whose answer names the copy refused, from what a deployment
// before 1.6.0 answered of an item it couldn't read, which says nothing.
func (a Answer) saysRefused() bool {
	return a.Said != SaidRefused || slices.ContainsFunc(a.Copies, func(c CopyAnswer) bool {
		return c.Said == SaidRefused
	})
}
