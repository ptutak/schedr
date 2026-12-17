package parcels

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	schedr "github.com/ptutak/schedr/go"
)

var (
	start = time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	eu    = schedr.Address{Federation: "acme", Sender: "prod-eu"}
	us    = schedr.Address{Federation: "other", Sender: "prod-us"}
)

func parcel() *schedr.Parcel {
	return &schedr.Parcel{
		ID: schedr.NewID(), Addressee: us, Depot: "orders", Data: json.RawMessage(`{"n":1}`),
		Deadline: start.Add(time.Hour),
	}
}

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

// from is the item as its reader opened it.
func from(sender schedr.Address, item schedr.Item) *schedr.OpenedItem {
	return &schedr.OpenedItem{Item: item, From: sender, Postman: "their-postman"}
}

func receipt(id string, said schedr.Said, reason, dag string) *schedr.Receipt {
	return &schedr.Receipt{ParcelID: id, Addressee: eu, Said: said, Reason: reason, DAG: dag, At: start}
}

func kinds(out []Outgoing) []schedr.Kind {
	var kinds []schedr.Kind
	for _, one := range out {
		kinds = append(kinds, one.Item.Kind())
	}
	return kinds
}

func TestAParcelRepeatsWholeThenIsProbedThenStops(t *testing.T) {
	ctx := context.Background()
	sender := &Sender{Store: &MemorySent{}}
	sent := parcel()
	must(sender.Send(ctx, "prod-eu", sent, schedr.AwaitsRead, start))
	at := start
	due := func(after time.Duration) []schedr.Kind {
		at = at.Add(after)
		return kinds(must(sender.Due(ctx, at, 10)))
	}
	whole, probe := []schedr.Kind{schedr.KindParcel}, []schedr.Kind{schedr.KindProbe}
	for _, step := range []struct {
		after time.Duration
		want  []schedr.Kind
	}{{0, whole}, {9 * time.Second, nil}, {time.Second, whole}, {19 * time.Second, nil}, {time.Second, whole}} {
		if got := due(step.after); !reflect.DeepEqual(got, step.want) {
			t.Fatalf("after %s at %s: got %v", step.after, at, got)
		}
	}
	// Delivered, but not every bus took it: whole still (one may have missed it).
	must(sender.Receive(ctx, from(us, receipt(sent.ID, schedr.SaidDelivered, "", ""))))
	if got := due(40 * time.Second); !reflect.DeepEqual(got, whole) {
		t.Errorf("not carried: got %v", got)
	}
	if err := sender.Carried(ctx, sent.ID); err != nil {
		t.Fatal(err)
	}
	if got := due(80 * time.Second); !reflect.DeepEqual(got, probe) {
		t.Errorf("delivered and carried: got %v", got)
	}
	now := must(sender.Receive(ctx, from(us, receipt(sent.ID, schedr.SaidRefused, "no such customer", ""))))
	if now.State != schedr.StateRefused || now.Reason != "no such customer" || now.Waiting(at) {
		t.Errorf("got %+v", now)
	}
	if got := due(30 * time.Minute); got != nil {
		t.Errorf("refused: got %v", got)
	}
}

// Refused with no delivered before it, in its first answer, and before every bus took it: it stops
// once carried, whatever it waited for.
func TestARefusedParcelIsDeliveredToo(t *testing.T) {
	ctx := context.Background()
	for _, awaits := range []schedr.Awaits{schedr.AwaitsDelivered, schedr.AwaitsRead} {
		sender := &Sender{Store: &MemorySent{}}
		sent := parcel()
		must(sender.Send(ctx, "prod-eu", sent, awaits, start))
		must(sender.Due(ctx, start, 10))
		now := must(sender.Receive(ctx, from(us, receipt(sent.ID, schedr.SaidRefused, "no", ""))))
		if now.Waiting(start) {
			t.Errorf("%s: waits", awaits)
		}
		if err := sender.Carried(ctx, sent.ID); err != nil {
			t.Fatal(err)
		}
		if out := must(sender.Due(ctx, start.Add(time.Minute), 10)); out != nil {
			t.Errorf("%s: got %v", awaits, out)
		}
	}
}

func TestOnlyItsAddresseesReceiptsCount(t *testing.T) {
	ctx := context.Background()
	sender := &Sender{Store: &MemorySent{}}
	sent := parcel()
	must(sender.Send(ctx, "prod-eu", sent, schedr.AwaitsRead, start))
	stranger := schedr.Address{Federation: "other", Sender: "prod-asia"}
	elsewhere := receipt(sent.ID, schedr.SaidRead, "", "")
	elsewhere.Addressee.Sender = "staging"
	for _, opened := range []*schedr.OpenedItem{
		from(stranger, receipt(sent.ID, schedr.SaidRead, "", "")),
		from(us, receipt(schedr.NewID(), schedr.SaidRead, "", "")),
		from(us, elsewhere),
	} {
		if now := must(sender.Receive(ctx, opened)); now != nil {
			t.Errorf("%+v moved %+v", opened, now)
		}
	}
	// A copy's receipt and a hint, its word known or not, are kept and move nothing.
	var now *Sent
	for _, r := range []*schedr.Receipt{
		receipt(sent.ID, schedr.SaidRead, "", "intake"), receipt(sent.ID, schedr.SaidRead, "", "intake"),
		receipt(sent.ID, schedr.SaidNotHere, "no_depot", ""), receipt(sent.ID, schedr.SaidNotHere, "too_far", ""),
		receipt(sent.ID, "postponed", "later", ""),
	} {
		now = must(sender.Receive(ctx, from(us, r)))
	}
	if now.State != schedr.StateSending || len(now.Receipts) != 3 || now.Receipts[1].Reason != "too_far" {
		t.Errorf("got %+v", now)
	}
	if _, err := sender.Receive(ctx, from(us, parcel())); err == nil {
		t.Error("a Parcel taken for a receipt")
	}
}

func TestAParcelSentAgainIsThatParcel(t *testing.T) {
	ctx := context.Background()
	sender := &Sender{Store: &MemorySent{}}
	sent := parcel()
	must(sender.Send(ctx, "prod-eu", sent, schedr.AwaitsRead, start))
	must(sender.Due(ctx, start, 1))
	again := *sent
	again.Deadline = start.Add(2 * time.Hour)
	if kept := must(sender.Send(ctx, "prod-eu", &again, schedr.AwaitsRead, start)); kept.Tries != 1 {
		t.Errorf("got %+v", kept)
	}
	again.Data = json.RawMessage(`{"n":2}`)
	if _, err := sender.Send(ctx, "prod-eu", &again, schedr.AwaitsRead, start); !errors.Is(err, ErrOther) {
		t.Errorf("got %v", err)
	}
	noted := *sent
	noted.Annotations = map[string]string{"hop": "1"}
	if _, err := sender.Send(ctx, "prod-eu", &noted, schedr.AwaitsRead, start); !errors.Is(err, ErrOther) {
		t.Errorf("other annotations: got %v", err)
	}
	// Past its deadline nothing goes out, and it is forgotten when asked.
	if out := must(sender.Due(ctx, start.Add(time.Hour), 1)); out != nil {
		t.Errorf("got %v", out)
	}
	if gone := must(sender.Forget(ctx, start.Add(61*time.Minute))); gone != 1 {
		t.Errorf("forgot %d", gone)
	}
	for name, send := range map[string]func() error{
		"a probe":   func() error { _, err := sender.Send(ctx, "a", &schedr.Probe{}, schedr.AwaitsRead, start); return err },
		"no sender": func() error { _, err := sender.Send(ctx, "", parcel(), schedr.AwaitsRead, start); return err },
		"awaits":    func() error { _, err := sender.Send(ctx, "a", parcel(), "opened", start); return err },
		"late": func() error {
			_, err := sender.Send(ctx, "a", parcel(), schedr.AwaitsRead, start.Add(time.Hour))
			return err
		},
	} {
		if send() == nil {
			t.Errorf("%s: sent", name)
		}
	}
}

func said(t *testing.T, taken Taken) string {
	t.Helper()
	if taken.Receipt == nil {
		return ""
	}
	if err := taken.Receipt.Validate(0); err != nil {
		t.Error(err)
	}
	if taken.Receipt.Addressee != eu {
		t.Errorf("a receipt for %s", taken.Receipt.Addressee)
	}
	return strings.TrimSuffix(string(taken.Receipt.Said)+" "+taken.Receipt.Reason, " ")
}

func TestAParcelIsTakenOnceAndEveryRepeatAnswered(t *testing.T) {
	ctx := context.Background()
	for _, end := range []string{"read", "refused no such customer", "expired aged"} {
		store := &MemoryReceived{}
		receiver := &Receiver{Name: "prod-us", Store: store}
		sent := parcel()
		probe := &schedr.Probe{ID: sent.ID, Addressee: us, Deadline: sent.Deadline}
		first := must(receiver.Take(ctx, from(eu, sent), start))
		if !first.New || said(t, first) != "delivered" {
			t.Fatalf("got %+v", first)
		}
		for _, item := range []schedr.Item{sent, probe} {
			again := must(receiver.Take(ctx, from(eu, item), start))
			if again.New || again.State != schedr.StateDelivered || said(t, again) != "delivered" {
				t.Errorf("got %+v", again)
			}
		}
		// Another sender's of the same ID is another Parcel.
		asia := schedr.Address{Federation: "other", Sender: "prod-asia"}
		if other := must(receiver.Take(ctx, from(asia, sent), start)); !other.New {
			t.Errorf("got %+v", other)
		}
		settle := map[string]func() (*schedr.Receipt, error){
			"read":                     func() (*schedr.Receipt, error) { return receiver.Read(ctx, first.Key, start) },
			"refused no such customer": func() (*schedr.Receipt, error) { return receiver.Refuse(ctx, first.Key, "no such customer", start) },
			"expired aged":             func() (*schedr.Receipt, error) { return receiver.Expire(ctx, first.Key, Aged, start) },
		}
		if got := said(t, Taken{Receipt: must(settle[end]())}); got != end {
			t.Errorf("got %s, want %s", got, end)
		}
		// Done is done: its state stays, its data is gone, a repeat hears it.
		for _, other := range settle {
			if got := said(t, Taken{Receipt: must(other())}); got != end {
				t.Errorf("got %s, want %s", got, end)
			}
		}
		if kept := must(store.Get(ctx, first.Key)); kept.Item.(*schedr.Parcel).Data != nil {
			t.Error("its data is kept")
		}
		if sent.Data == nil {
			t.Error("the caller's Parcel changed")
		}
		if again := must(receiver.Take(ctx, from(eu, sent), start)); again.New || said(t, again) != end {
			t.Errorf("got %+v", again)
		}
		// Remembered to its deadline and an hour's margin, then forgotten; the other is still open.
		if gone := must(receiver.Forget(ctx, start.Add(2*time.Hour))); gone != 0 {
			t.Errorf("forgot %d early", gone)
		}
		if gone := must(receiver.Forget(ctx, start.Add(2*time.Hour+time.Second))); gone != 1 {
			t.Errorf("forgot %d", gone)
		}
	}
}

func TestWhatIsntTakenIsHintedAt(t *testing.T) {
	ctx := context.Background()
	receiver := &Receiver{Name: "prod-us", Store: &MemoryReceived{}, Accept: func(_ context.Context, opened *schedr.OpenedItem) (string, error) {
		switch item := opened.Item.(type) {
		case *schedr.Reply:
			return NothingToAnswer, nil
		case *schedr.Parcel:
			if item.Depot != "orders" {
				return NoDepot, nil
			}
		}
		return "", nil
	}}
	nowhere, far, late := parcel(), parcel(), parcel()
	nowhere.Depot = "invoices"
	far.Deadline = start.Add(7*24*time.Hour + time.Hour + time.Second)
	late.Deadline = far.Deadline.Add(-time.Second)
	reply := &schedr.Reply{ID: schedr.NewID(), Addressee: us, InReplyTo: schedr.NewID(), Deadline: start}
	probe := &schedr.Probe{ID: schedr.NewID(), Addressee: us, Deadline: start}
	for _, c := range []struct {
		item schedr.Item
		want string
	}{
		{nowhere, "not_here no_depot"}, {far, "not_here too_far"}, {late, "delivered"},
		{reply, "not_here nothing_to_answer"}, {probe, "not_here unknown"},
	} {
		taken := must(receiver.Take(ctx, from(eu, c.item), start))
		if got := said(t, taken); got != c.want || taken.New != (c.want == "delivered") {
			t.Errorf("%T: got %s, want %s", c.item, got, c.want)
		}
	}
	if _, err := receiver.Take(ctx, from(eu, receipt(schedr.NewID(), schedr.SaidRead, "", "")), start); err == nil {
		t.Error("a receipt taken")
	}
	bad := parcel()
	bad.ID = "p1"
	if _, err := receiver.Take(ctx, from(eu, bad), start); err == nil {
		t.Error("an ID that is no UUID taken")
	}
	key := Key{From: eu, ID: late.ID}
	for _, reason := range []string{"", "a\nb", strings.Repeat("x", 201)} {
		if _, err := receiver.Refuse(ctx, key, reason, start); err == nil {
			t.Errorf("refused for %q", reason)
		}
	}
	if _, err := receiver.Expire(ctx, key, "bored", start); err == nil {
		t.Error("expired for another reason")
	}
	if _, err := receiver.Read(ctx, Key{From: us, ID: late.ID}, start); !errors.Is(err, ErrNotKept) {
		t.Errorf("got %v", err)
	}
}

// Many at once: one is new, the rest repeats.
func TestOneOfManyTakesIsNew(t *testing.T) {
	receiver := &Receiver{Name: "prod-us", Store: &MemoryReceived{}}
	sent := parcel()
	news := make(chan bool)
	for range 50 {
		go func() { news <- must(receiver.Take(context.Background(), from(eu, sent), start)).New }()
	}
	count := 0
	for range 50 {
		if <-news {
			count++
		}
	}
	if count != 1 {
		t.Errorf("%d new", count)
	}
}

// A store keeps its own: a program may change what it gave and what it got.
func TestAStoreKeepsItsOwn(t *testing.T) {
	ctx := context.Background()
	sender := &Sender{Store: &MemorySent{}}
	sent := parcel()
	sent.Annotations = map[string]string{"hop": "1"}
	id := sent.ID
	kept := must(sender.Send(ctx, "prod-eu", sent, schedr.AwaitsRead, start))
	for _, item := range []*schedr.Parcel{sent, kept.Item.(*schedr.Parcel)} {
		item.ID = schedr.NewID()
		item.Data[5] = '9'
		item.Annotations["hop"] = "2"
	}
	out := must(sender.Due(ctx, start, 1))
	if len(out) != 1 {
		t.Fatal("not due")
	}
	given := out[0].Item.(*schedr.Parcel)
	if given.ID != id || string(given.Data) != `{"n":1}` || given.Annotations["hop"] != "1" {
		t.Errorf("got %+v", given)
	}
	store := &MemoryReceived{}
	receiver := &Receiver{Name: "prod-us", Store: store}
	came := parcel()
	key := must(receiver.Take(ctx, from(eu, came), start)).Key
	came.Data[5] = '9'
	must(store.Get(ctx, key)).Item.(*schedr.Parcel).Data[5] = '9'
	if data := must(store.Get(ctx, key)).Item.(*schedr.Parcel).Data; string(data) != `{"n":1}` {
		t.Errorf("got %s", data)
	}
}

func TestTheSameDataWrittenOtherwiseIsTheSameParcel(t *testing.T) {
	ctx := context.Background()
	sender := &Sender{Store: &MemorySent{}}
	one := parcel()
	one.Data = json.RawMessage(`{"a":1,"b":[9007199254740993]}`)
	must(sender.Send(ctx, "prod-eu", one, schedr.AwaitsRead, start))
	again := *one
	again.Data = json.RawMessage(`{ "b": [9007199254740993], "a": 1 }`)
	must(sender.Send(ctx, "prod-eu", &again, schedr.AwaitsRead, start))
	again.Data = json.RawMessage(`{"a":1,"b":[9007199254740992]}`)
	if _, err := sender.Send(ctx, "prod-eu", &again, schedr.AwaitsRead, start); !errors.Is(err, ErrOther) {
		t.Errorf("got %v", err)
	}
}

// Published again by whoever kept a copy, after this side forgot it: not taken, its handler not run twice.
func TestAParcelForgottenIsntTakenAgain(t *testing.T) {
	ctx := context.Background()
	receiver := &Receiver{Name: "prod-us", Store: &MemoryReceived{}}
	sent := parcel()
	key := must(receiver.Take(ctx, from(eu, sent), start)).Key
	must(receiver.Read(ctx, key, start))
	late := sent.Deadline.Add(time.Hour + time.Second)
	if gone := must(receiver.Forget(ctx, late)); gone != 1 {
		t.Fatalf("forgot %d", gone)
	}
	if again := must(receiver.Take(ctx, from(eu, sent), late)); again.New || said(t, again) != "not_here too_late" {
		t.Errorf("got %+v", again)
	}
}

func TestAnnotationsDecideNothingHere(t *testing.T) {
	sent := parcel()
	sent.Annotations = map[string]string{"a key no schedr takes": strings.Repeat("x", 5000)}
	if taken := must((&Receiver{Name: "prod-us", Store: &MemoryReceived{}}).Take(context.Background(), from(eu, sent), start)); !taken.New {
		t.Errorf("got %+v", taken)
	}
}

// What is for another deployment of the federation is neither taken nor answered.
func TestAnotherNamesParcelIsLeftAlone(t *testing.T) {
	ctx := context.Background()
	store := &MemoryReceived{}
	receiver := &Receiver{Name: "payroll", Store: store}
	sent := parcel()
	probe := &schedr.Probe{ID: sent.ID, Addressee: us, Deadline: sent.Deadline}
	for _, item := range []schedr.Item{sent, probe} {
		if taken := must(receiver.Take(ctx, from(eu, item), start)); taken.New || taken.Receipt != nil {
			t.Errorf("got %+v", taken)
		}
	}
	if _, err := (&Receiver{Store: store}).Take(ctx, from(eu, sent), start); err == nil {
		t.Error("taken for no name")
	}
}

// A reply is taken for a Parcel sent from here, from the deployment it went to alone.
func TestAReplyIsFromWhoWasAsked(t *testing.T) {
	ctx := context.Background()
	sentStore := &MemorySent{}
	asked := parcel()
	must((&Sender{Store: sentStore}).Send(ctx, "prod-eu", asked, schedr.AwaitsDelivered, start))
	receiver := &Receiver{Name: "prod-eu", Store: &MemoryReceived{}, Sent: sentStore}
	reply := func(to string) *schedr.Reply {
		return &schedr.Reply{ID: schedr.NewID(), Addressee: eu, InReplyTo: to, Deadline: start.Add(time.Hour)}
	}
	stranger := schedr.Address{Federation: "other", Sender: "prod-asia"}
	for _, c := range []struct {
		from   schedr.Address
		reply  *schedr.Reply
		reason string
	}{
		{stranger, reply(asked.ID), NotItsAddressee}, {us, reply(schedr.NewID()), NothingToAnswer}, {us, reply(asked.ID), ""},
	} {
		taken := must(receiver.Take(ctx, from(c.from, c.reply), start))
		if taken.New != (c.reason == "") || taken.Receipt.Reason != c.reason {
			t.Errorf("%s: got %+v, %+v", c.from, taken, taken.Receipt)
		}
	}
	other := &Receiver{Name: "staging", Store: &MemoryReceived{}, Sent: sentStore}
	stray := reply(asked.ID)
	stray.Addressee.Sender = "staging"
	if taken := must(other.Take(ctx, from(us, stray), start)); taken.Receipt.Reason != NothingToAnswer {
		t.Errorf("got %+v", taken.Receipt)
	}
}

func TestAReceiptSchedrWouldntTakeMovesNothing(t *testing.T) {
	ctx := context.Background()
	sender := &Sender{Store: &MemorySent{}}
	sent := parcel()
	must(sender.Send(ctx, "prod-eu", sent, schedr.AwaitsRead, start))
	for _, r := range []*schedr.Receipt{
		receipt(sent.ID, schedr.SaidRead, "done\nINJECTED", ""), receipt(sent.ID, schedr.SaidRead, strings.Repeat("x", 201), ""),
	} {
		if _, err := sender.Receive(ctx, from(us, r)); err == nil {
			t.Errorf("%q taken", r.Reason)
		}
	}
	if kept := must(sender.Store.Get(ctx, sent.ID)); kept.State != schedr.StateSending || kept.Receipts != nil {
		t.Errorf("got %+v", kept)
	}
}

// What Update hands out is the caller's, kept or not.
func TestAnUpdatedParcelIsTheStoresOwn(t *testing.T) {
	ctx := context.Background()
	sent, received := &MemorySent{}, &MemoryReceived{}
	one := parcel()
	must((&Sender{Store: sent}).Send(ctx, "prod-eu", one, schedr.AwaitsRead, start))
	key := must((&Receiver{Name: "prod-us", Store: received}).Take(ctx, from(eu, one), start)).Key
	var gave *Sent
	must(sent.Update(ctx, one.ID, func(s *Sent) { gave = s; s.Reason = "kept" }))
	gave.State, gave.Item.(*schedr.Parcel).Data[5] = schedr.StateRead, '9'
	if kept := must(sent.Get(ctx, one.ID)); kept.Reason != "kept" || kept.State != schedr.StateSending ||
		string(kept.Item.(*schedr.Parcel).Data) != `{"n":1}` {
		t.Errorf("got %+v", kept)
	}
	var took *Received
	must(received.Update(ctx, key, func(r *Received) { took = r; r.Reason = "kept" }))
	took.State = schedr.StateRead
	if kept := must(received.Get(ctx, key)); kept.Reason != "kept" || kept.State != schedr.StateDelivered {
		t.Errorf("got %+v", kept)
	}
}

// A newer schedr's word about one DAG's copy says nothing of the Parcel, and is kept.
func TestAWordNotKnownOfACopyIsAHint(t *testing.T) {
	ctx := context.Background()
	sender := &Sender{Store: &MemorySent{}}
	sent := parcel()
	must(sender.Send(ctx, "prod-eu", sent, schedr.AwaitsRead, start))
	kept := must(sender.Receive(ctx, from(us, receipt(sent.ID, "postponed", "later", "intake"))))
	if kept.State != schedr.StateSending || len(kept.Receipts) != 1 {
		t.Errorf("got %+v", kept)
	}
}
