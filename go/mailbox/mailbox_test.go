package mailbox

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	schedr "github.com/ptutak/schedr/go"
)

const id = "0193a000-0000-7000-8000-000000000001"

var (
	at = time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	eu = schedr.Address{Federation: "acme", Sender: "prod-eu"}
)

// answering is a client of a mailbox that takes one call, as the test wants it, and answers.
func answering(t *testing.T, want, body string, status int, answer string) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Method + " " + r.URL.RequestURI(); got != want {
			t.Errorf("called %s, want %s", got, want)
		}
		if got := r.Header.Get("x-schedr-postman-token"); got != "secret" {
			t.Errorf("token %q", got)
		}
		given, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if body != "" {
			var a, b any
			if err := errors.Join(json.Unmarshal(given, &a), json.Unmarshal([]byte(body), &b)); err != nil {
				t.Error(err)
			}
			if !reflect.DeepEqual(a, b) {
				t.Errorf("given\n%s, want\n%s", given, body)
			}
		}
		if status == http.StatusFound {
			w.Header().Set("Location", "/elsewhere")
		}
		w.WriteHeader(status)
		io.WriteString(w, answer)
	}))
	t.Cleanup(server.Close)
	return &Client{URL: server.URL + "/", Token: "secret", Postman: "p", Federation: "acme", Version: "1", Copy: "c"}
}

const introduced = "?copy=c&federation=acme&postman=p&version=1"

func TestAnOutboxIsFetched(t *testing.T) {
	c := answering(t, "GET /outbox"+introduced, "", 200, `{"sender": "prod-eu", "inbox_max_bytes": 9,
		"inbox_max_messages": 3, "newer": 1, "listening": [{"listened": "orders.", "messages": ["trusted"]},
		{"listened": "paid", "messages": ["anyone"]}], "messages": [{"id": "`+id+`", "name": "a", "key": "k",
		"data": {"n": 1}, "annotations": {"hop": "1"}, "at": "2026-12-17T10:00:00Z", "sent_at": "2026-12-17T10:00:00Z"}]}`)
	outbox, err := c.Outbox(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := schedr.Message{ID: id, Name: "a", Key: "k", Data: json.RawMessage(`{"n": 1}`), At: at,
		Annotations: map[string]string{"hop": "1"}}
	if outbox.Sender != "prod-eu" || outbox.MaxMessages != 3 || !reflect.DeepEqual(outbox.Messages, []schedr.Message{want}) {
		t.Errorf("got %+v", outbox)
	}
	prefix, name := outbox.Listening[0], outbox.Listening[1]
	if !prefix.Takes("orders.paid") || prefix.Takes("orders") || !name.Takes("paid") || name.Takes("paid.late") {
		t.Errorf("got %+v", outbox.Listening)
	}
}

func TestAnOutboxHeldByAnotherCopySaysSo(t *testing.T) {
	c := answering(t, "GET /outbox"+introduced, "", 409, `{"holder": "other", "until": "2026-12-17T10:00:00Z"}`)
	_, err := c.Outbox(context.Background())
	var held *HeldError
	if !errors.As(err, &held) || held.Holder != "other" || !held.Until.Equal(at) {
		t.Errorf("got %v", err)
	}
}

func TestMessagesAreDeliveredAndAcked(t *testing.T) {
	message := schedr.Message{ID: id, Name: "a", Key: "k<", At: at, Annotations: map[string]string{"hop": "1"}}
	c := answering(t, "POST /inbox", `{"messages": [
		{"id": "`+id+`", "name": "a", "key": "k<", "data": null, "at": "2026-12-17T10:00:00Z",
		 "federation": "acme", "sender": "prod-eu", "own": true},
		{"id": "`+id+`", "name": "a", "key": "k<", "data": null, "at": "2026-12-17T10:00:00Z",
		 "federation": null, "sender": null, "own": false}]}`, 200, `{"stored": 2, "repeated": 0, "dropped": 0, "unaccepted": 0}`)
	err := c.Deliver(context.Background(), []schedr.OpenedMessage{
		{Message: message, From: eu, Own: true},
		{Message: message, Unverified: schedr.Unsigned},
	})
	if err != nil {
		t.Error(err)
	}
	c = answering(t, "POST /outbox/ack", `{"ids": ["a", "b"], "unheard": ["b"]}`, 200, `{"acked": 2}`)
	if err := c.Ack(context.Background(), []string{"a", "b"}, []string{"b"}); err != nil {
		t.Error(err)
	}
	c = answering(t, "POST /outbox/ack", `{"ids": []}`, 200, `{"acked": 0}`)
	if err := c.Ack(context.Background(), nil, nil); err != nil {
		t.Error(err)
	}
}

func TestItemsAreFetched(t *testing.T) {
	c := answering(t, "GET /parcels/out"+introduced, "", 200, `{"sender": "prod-eu", "items": [
		{"kind": "parcel", "id": "`+id+`", "to_federation": "other", "to_sender": "us", "depot": "orders",
		 "key": "k", "data": null, "annotations": {"hop": "1"}, "deadline": "2026-12-17T10:00:00Z"},
		{"kind": "reply", "id": "`+id+`", "to_federation": "other", "to_sender": "us", "in_reply_to": "x",
		 "data": 1, "deadline": "2026-12-17T10:00:00Z"},
		{"kind": "recall", "id": "`+id+`", "to_federation": "other", "to_sender": "us", "deadline": "2026-12-17T10:00:00Z"},
		{"kind": "probe", "id": "`+id+`", "to_federation": "other", "to_sender": "us", "deadline": "2026-12-17T10:00:00Z"}]}`)
	sender, items, err := c.Items(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	us := schedr.Address{Federation: "other", Sender: "us"}
	want := []schedr.Item{
		&schedr.Parcel{ID: id, Addressee: us, Depot: "orders", Key: "k", Data: json.RawMessage("null"),
			Deadline: at, Annotations: map[string]string{"hop": "1"}},
		&schedr.Reply{ID: id, Addressee: us, InReplyTo: "x", Data: json.RawMessage("1"), Deadline: at},
		&schedr.Probe{ID: id, Addressee: us, Deadline: at},
	}
	if sender != "prod-eu" || !reflect.DeepEqual(items, want) {
		t.Errorf("got %s, %+v", sender, items)
	}
}

func TestItemsAreDeliveredAndAnswered(t *testing.T) {
	us := schedr.Address{Federation: "other", Sender: "us"}
	items := []schedr.OpenedItem{
		{From: eu, Item: &schedr.Parcel{ID: id, Addressee: us, Depot: "orders", Deadline: at,
			Annotations: map[string]string{"hop": "1"}}},
		{From: eu, Own: true, Item: &schedr.Reply{ID: id, Addressee: us, InReplyTo: "x", Key: "k",
			Data: json.RawMessage("1"), Deadline: at}},
		{From: eu, Item: &schedr.Probe{ID: id, Addressee: us, Deadline: at}},
	}
	body := `{"items": [
		{"kind": "parcel", "id": "` + id + `", "federation": "acme", "sender": "prod-eu", "own": false,
		 "depot": "orders", "key": null, "in_reply_to": null, "data": null, "deadline": "2026-12-17T10:00:00Z"},
		{"kind": "reply", "id": "` + id + `", "federation": "acme", "sender": "prod-eu", "own": true,
		 "depot": null, "key": "k", "in_reply_to": "x", "data": 1, "deadline": "2026-12-17T10:00:00Z"},
		{"kind": "probe", "id": "` + id + `", "federation": "acme", "sender": "prod-eu", "own": false,
		 "depot": null, "key": null, "in_reply_to": null, "data": null, "deadline": "2026-12-17T10:00:00Z"}]}`
	c := answering(t, "POST /parcels/in", body, 200, `{"answers": [{"id": "`+id+`", "said": "delivered"},
		{"id": "`+id+`", "said": "not_here", "reason": "unknown"},
		{"id": "`+id+`", "said": "refused", "reason": "no", "copies": [{"dag": "a", "said": "refused", "reason": "no"}]}]}`)
	answers, err := c.DeliverItems(context.Background(), items)
	if err != nil {
		t.Fatal(err)
	}
	want := []schedr.Answer{
		{Said: schedr.SaidDelivered}, {Said: schedr.SaidNotHere, Reason: "unknown"},
		{Said: schedr.SaidRefused, Reason: "no", Copies: []schedr.CopyAnswer{{DAG: "a", Said: schedr.SaidRefused, Reason: "no"}}},
	}
	if !reflect.DeepEqual(answers, want) {
		t.Errorf("got %+v", answers)
	}
	c = answering(t, "POST /parcels/in", "", 200, `{"answers": []}`)
	if _, err := c.DeliverItems(context.Background(), items); err == nil {
		t.Error("no answer to each, taken")
	}
	if _, err := c.DeliverItems(context.Background(), []schedr.OpenedItem{{Item: &schedr.Receipt{}}}); err == nil {
		t.Error("a receipt delivered as an item")
	}
}

func TestReceiptsAreHanded(t *testing.T) {
	c := answering(t, "POST /parcels/receipts", `{"carried": ["b"], "receipts": [{"parcel_id": "`+id+`",
		"said": "refused", "reason": "no", "dag": null, "federation": "acme", "sender": "prod-eu",
		"postman": "theirs", "at": "2026-12-17T10:00:00Z"}]}`, 200, `{"kept": [true]}`)
	receipt := schedr.Receipt{ParcelID: id, Said: schedr.SaidRefused, Reason: "no", At: at}
	kept, err := c.Receipts(context.Background(), []schedr.OpenedItem{{Item: &receipt, From: eu, Postman: "theirs"}}, []string{"b"})
	if err != nil || !reflect.DeepEqual(kept, []bool{true}) {
		t.Errorf("got %v, %v", kept, err)
	}
}

// A redirect isn't followed: the token would go there too.
func TestAnswersOtherThanSuccessAreErrors(t *testing.T) {
	for _, status := range []int{302, 403, 503} {
		c := answering(t, "GET /parcels/out"+introduced, "", status, "no postman of mine")
		_, _, err := c.Items(context.Background())
		var refused *StatusError
		if !errors.As(err, &refused) || refused.Status != status || !strings.Contains(err.Error(), "no postman") {
			t.Errorf("%d: got %v", status, err)
		}
	}
	c := answering(t, "GET /parcels/out"+introduced, "", 200, "<html>")
	if _, _, err := c.Items(context.Background()); err == nil {
		t.Error("a page taken for an answer")
	}
}

// A proxy's page, whatever its status, says nothing was delivered or acked.
func TestOnlyTheMailboxsOwnAnswerCounts(t *testing.T) {
	for _, answer := range []struct {
		status int
		body   string
	}{
		{200, "<html>sign in</html>"}, {200, "{}"}, {200, `{"stored": null}`}, {200, ""}, {200, "[1]"}, {200, "null"},
		{200, `{"acked": false, "stored": false, "repeated": 0, "dropped": false, "unaccepted": 0, "messages": 1,
			"items": 1, "kept": 1, "answers": 1}`},
		{200, `{"acked": -1, "stored": 1, "dropped": 0}`},
		{202, `{"acked": 1, "stored": 1, "dropped": 0, "messages": [], "items": [], "kept": [], "answers": []}`},
		{204, ""},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(answer.status)
			io.WriteString(w, answer.body)
		}))
		c := &Client{URL: server.URL, Postman: "p", Copy: "c", Federation: "f", Version: "v"}
		ctx := context.Background()
		for what, call := range map[string]func() error{
			"Outbox":       func() error { _, err := c.Outbox(ctx); return err },
			"Ack":          func() error { return c.Ack(ctx, nil, nil) },
			"Deliver":      func() error { return c.Deliver(ctx, nil) },
			"Items":        func() error { _, _, err := c.Items(ctx); return err },
			"DeliverItems": func() error { _, err := c.DeliverItems(ctx, nil); return err },
			"Receipts":     func() error { _, err := c.Receipts(ctx, nil, nil); return err },
		} {
			if call() == nil {
				t.Errorf("%s took %d %q for an answer", what, answer.status, answer.body)
			}
		}
		server.Close()
	}
}
