// Package mailbox calls a deployment's mailbox port, as its federation's postman does: it fetches what
// the deployment sends, delivers what comes for it, and hands it the receipts. A program calls it to
// stand in for schedr-postman.
//
// A deployment proves its postman by a token (`[webserver] mailbox_token_file`), by its certificate, or
// by its mesh: set Client.Token, or an HTTP client presenting the certificate.
package mailbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	schedr "github.com/ptutak/schedr/go"
)

// tokenHeader carries the postman's token.
const tokenHeader = "x-schedr-postman-token"

// maxAnswer is more than any answer takes: a batch is bound by the deployment's own limits.
const maxAnswer = 256 << 20

// Client calls one deployment's mailbox.
type Client struct {
	// URL is the mailbox port's, such as `http://schedr-webserver:8081`.
	URL string
	// Token proves the postman, if the deployment asks for one.
	Token string
	// HTTP makes the calls; nil for one that waits 30 s at most. It must follow no redirect: the
	// token would go there too. The one made for nil doesn't.
	HTTP *http.Client
	// Postman, Federation and Version say who calls: the postman's id, shared by its copies, its
	// federation, and the program's version, shown on the Deployments page.
	Postman    string
	Federation string
	Version    string
	// Copy is this copy's own UUID, new each start (schedr.NewID): one copy at a time fetches.
	Copy string
}

// HeldError says another copy of the postman fetches this deployment's messages for now.
type HeldError struct {
	// Holder is the other copy.
	Holder string `json:"holder"`
	// Until is when its turn ends unless it fetches again.
	Until time.Time `json:"until"`
}

// Error says who holds it and until when.
func (e *HeldError) Error() string {
	return fmt.Sprintf("mailbox: held by copy %s until %s", e.Holder, e.Until.UTC().Format(time.RFC3339))
}

// StatusError is an answer other than success.
type StatusError struct {
	Status int
	// Body is the start of what it said.
	Body string
}

// Error says the status and the start of the answer.
func (e *StatusError) Error() string {
	return fmt.Sprintf("mailbox: %d %s: %s", e.Status, http.StatusText(e.Status), e.Body)
}

// Listener is a name the deployment listens to, or a prefix ending with a dot.
type Listener struct {
	Listened string `json:"listened"`
	// Messages says whose messages it takes, as the deployment writes it.
	Messages json.RawMessage `json:"messages"`
}

// Takes says whether a message of this name is listened to.
func (l Listener) Takes(name string) bool {
	if strings.HasSuffix(l.Listened, ".") {
		return strings.HasPrefix(name, l.Listened)
	}
	return name == l.Listened
}

// Outbox is the messages the deployment sends, and what it listens to.
type Outbox struct {
	// Sender is its sender name; empty for a deployment that sends nothing.
	Sender string
	// MaxBytes and MaxMessages bound one delivery to it ([Client.Deliver], [Client.DeliverItems]).
	MaxBytes    int
	MaxMessages int
	Messages    []schedr.Message
	Listening   []Listener
}

// Outbox fetches the messages due, the oldest first: they come again until acked. The error is a
// [*HeldError] while another copy has the turn.
func (c *Client) Outbox(ctx context.Context) (*Outbox, error) {
	var read struct {
		Sender      *string    `json:"sender"`
		MaxBytes    int        `json:"inbox_max_bytes"`
		MaxMessages int        `json:"inbox_max_messages"`
		Listening   []Listener `json:"listening"`
		Messages    []struct {
			ID          string            `json:"id"`
			Name        string            `json:"name"`
			Key         string            `json:"key"`
			Data        json.RawMessage   `json:"data"`
			Annotations map[string]string `json:"annotations"`
			At          time.Time         `json:"at"`
		} `json:"messages"`
	}
	err := c.call(ctx, http.MethodGet, "/outbox?"+c.introduction(), nil, &read, "messages")
	var refused *StatusError
	if errors.As(err, &refused) && refused.Status == http.StatusConflict {
		held := &HeldError{}
		if json.Unmarshal([]byte(refused.Body), held) == nil && held.Holder != "" {
			return nil, held
		}
	}
	if err != nil {
		return nil, err
	}
	outbox := &Outbox{MaxBytes: read.MaxBytes, MaxMessages: read.MaxMessages, Listening: read.Listening}
	if read.Sender != nil {
		outbox.Sender = *read.Sender
	}
	for _, m := range read.Messages {
		outbox.Messages = append(outbox.Messages, schedr.Message{
			ID: m.ID, Name: m.Name, Key: m.Key, Data: m.Data, At: m.At, Annotations: m.Annotations,
		})
	}
	return outbox, nil
}

// Ack says these messages were handed to everyone who takes them: they leave the outbox. unheard are
// those of them nobody listened to, shown on their runs.
func (c *Client) Ack(ctx context.Context, ids, unheard []string) error {
	body := struct {
		IDs     []string `json:"ids"`
		Unheard []string `json:"unheard,omitempty"`
	}{orEmpty(ids), unheard}
	var read struct {
		Acked uint64 `json:"acked"`
	}
	return c.call(ctx, http.MethodPost, "/outbox/ack", body, &read, "acked")
}

// Deliver hands messages to the inbox, which drops those it has by their ID. Their annotations end here:
// no deployment is given them.
func (c *Client) Deliver(ctx context.Context, messages []schedr.OpenedMessage) error {
	type delivered struct {
		ID         string          `json:"id"`
		Name       string          `json:"name"`
		Key        string          `json:"key"`
		Data       json.RawMessage `json:"data"`
		At         time.Time       `json:"at"`
		Federation *string         `json:"federation"`
		Sender     *string         `json:"sender"`
		Own        bool            `json:"own"`
	}
	body := struct {
		Messages []delivered `json:"messages"`
	}{make([]delivered, 0, len(messages))}
	for _, m := range messages {
		one := delivered{ID: m.ID, Name: m.Name, Key: m.Key, Data: orNull(m.Data), At: m.At.UTC()}
		if m.Unverified == "" {
			one.Federation, one.Sender, one.Own = &m.From.Federation, &m.From.Sender, m.Own
		}
		body.Messages = append(body.Messages, one)
	}
	var read struct {
		Stored     uint64 `json:"stored"`
		Repeated   uint64 `json:"repeated"`
		Dropped    uint64 `json:"dropped"`
		Unaccepted uint64 `json:"unaccepted"`
	}
	return c.call(ctx, http.MethodPost, "/inbox", body, &read, "stored", "repeated", "dropped", "unaccepted")
}

// Items fetches the Parcels, replies and probes due, each repeated by the deployment until its receipt or
// its deadline, and the sender name they go out under.
func (c *Client) Items(ctx context.Context) (sender string, items []schedr.Item, err error) {
	var read struct {
		Sender *string `json:"sender"`
		Items  []struct {
			Kind         schedr.Kind       `json:"kind"`
			ID           string            `json:"id"`
			ToFederation string            `json:"to_federation"`
			ToSender     string            `json:"to_sender"`
			Depot        string            `json:"depot"`
			Key          string            `json:"key"`
			InReplyTo    string            `json:"in_reply_to"`
			Data         json.RawMessage   `json:"data"`
			Annotations  map[string]string `json:"annotations"`
			Deadline     time.Time         `json:"deadline"`
		} `json:"items"`
	}
	if err := c.call(ctx, http.MethodGet, "/parcels/out?"+c.introduction(), nil, &read, "items"); err != nil {
		return "", nil, err
	}
	for _, one := range read.Items {
		to := schedr.Address{Federation: one.ToFederation, Sender: one.ToSender}
		switch one.Kind {
		case schedr.KindParcel:
			items = append(items, &schedr.Parcel{
				ID: one.ID, Addressee: to, Depot: one.Depot, Key: one.Key, InReplyTo: one.InReplyTo,
				Data: one.Data, Deadline: one.Deadline, Annotations: one.Annotations,
			})
		case schedr.KindReply:
			items = append(items, &schedr.Reply{
				ID: one.ID, Addressee: to, InReplyTo: one.InReplyTo, Key: one.Key, Data: one.Data,
				Deadline: one.Deadline, Annotations: one.Annotations,
			})
		case schedr.KindProbe:
			items = append(items, &schedr.Probe{ID: one.ID, Addressee: to, Deadline: one.Deadline})
		}
		// Another kind is a newer deployment's: left there, as its postman leaves it.
	}
	if read.Sender != nil {
		sender = *read.Sender
	}
	return sender, items, nil
}

// DeliverItems hands Parcels, replies and probes to the deployment and gives its answer to each, in their
// order, for schedr.Merge and the receipts to send back. Their annotations end here. A receipt is handed
// by [Client.Receipts].
func (c *Client) DeliverItems(ctx context.Context, items []schedr.OpenedItem) ([]schedr.Answer, error) {
	type delivered struct {
		Kind       schedr.Kind      `json:"kind"`
		ID         string           `json:"id"`
		Federation string           `json:"federation"`
		Sender     string           `json:"sender"`
		Own        bool             `json:"own"`
		Depot      *string          `json:"depot"`
		Key        *string          `json:"key"`
		InReplyTo  *string          `json:"in_reply_to"`
		Data       *json.RawMessage `json:"data"`
		Deadline   time.Time        `json:"deadline"`
	}
	body := struct {
		Items []delivered `json:"items"`
	}{make([]delivered, 0, len(items))}
	for _, opened := range items {
		one := delivered{
			Kind: opened.Item.Kind(), ID: opened.Item.About(), Federation: opened.From.Federation,
			Sender: opened.From.Sender, Own: opened.Own,
		}
		switch item := opened.Item.(type) {
		case *schedr.Parcel:
			data := orNull(item.Data)
			one.Depot, one.Key, one.InReplyTo = &item.Depot, orNone(item.Key), orNone(item.InReplyTo)
			one.Data, one.Deadline = &data, item.Deadline.UTC()
		case *schedr.Reply:
			data := orNull(item.Data)
			one.InReplyTo, one.Key = &item.InReplyTo, orNone(item.Key)
			one.Data, one.Deadline = &data, item.Deadline.UTC()
		case *schedr.Probe:
			one.Deadline = item.Deadline.UTC()
		default:
			return nil, fmt.Errorf("mailbox: a %s isn't delivered so", item.Kind())
		}
		body.Items = append(body.Items, one)
	}
	var read struct {
		Answers []struct {
			ID     string      `json:"id"`
			Said   schedr.Said `json:"said"`
			Reason string      `json:"reason"`
			Copies []struct {
				DAG    string      `json:"dag"`
				Said   schedr.Said `json:"said"`
				Reason string      `json:"reason"`
			} `json:"copies"`
		} `json:"answers"`
	}
	if err := c.call(ctx, http.MethodPost, "/parcels/in", body, &read, "answers"); err != nil {
		return nil, err
	}
	if len(read.Answers) != len(items) {
		return nil, fmt.Errorf("mailbox: %d answers to %d items: not a mailbox's answer", len(read.Answers), len(items))
	}
	answers := make([]schedr.Answer, len(items))
	for i, one := range read.Answers {
		answers[i] = schedr.Answer{Said: one.Said, Reason: one.Reason}
		for _, copied := range one.Copies {
			answers[i].Copies = append(answers[i].Copies, schedr.CopyAnswer(copied))
		}
	}
	return answers, nil
}

// Receipts hands the deployment receipts and hints about Parcels it may have sent, each a
// *schedr.Receipt opened, and says which of the Parcels it gave every bus took: those go out whole until
// then. Which were about one of its own comes back, in order.
func (c *Client) Receipts(ctx context.Context, receipts []schedr.OpenedItem, carried []string) ([]bool, error) {
	type handed struct {
		ParcelID   string      `json:"parcel_id"`
		Said       schedr.Said `json:"said"`
		Reason     *string     `json:"reason"`
		DAG        *string     `json:"dag"`
		Federation string      `json:"federation"`
		Sender     string      `json:"sender"`
		Postman    string      `json:"postman"`
		At         time.Time   `json:"at"`
	}
	body := struct {
		Receipts []handed `json:"receipts"`
		Carried  []string `json:"carried,omitempty"`
	}{make([]handed, 0, len(receipts)), carried}
	for _, opened := range receipts {
		receipt, ok := opened.Item.(*schedr.Receipt)
		if !ok {
			return nil, fmt.Errorf("mailbox: a %s isn't a receipt", opened.Item.Kind())
		}
		body.Receipts = append(body.Receipts, handed{
			ParcelID: receipt.ParcelID, Said: receipt.Said, Reason: orNone(receipt.Reason),
			DAG: orNone(receipt.DAG), Federation: opened.From.Federation, Sender: opened.From.Sender,
			Postman: opened.Postman, At: receipt.At.UTC(),
		})
	}
	var read struct {
		Kept []bool `json:"kept"`
	}
	if err := c.call(ctx, http.MethodPost, "/parcels/receipts", body, &read, "kept"); err != nil {
		return nil, err
	}
	if len(read.Kept) != len(receipts) {
		return nil, fmt.Errorf("mailbox: %d answers to %d receipts: not a mailbox's answer", len(read.Kept), len(receipts))
	}
	return read.Kept, nil
}

func (c *Client) introduction() string {
	return url.Values{
		"postman": {c.Postman}, "copy": {c.Copy}, "federation": {c.Federation}, "version": {c.Version},
	}.Encode()
}

var defaultHTTP = &http.Client{
	Timeout:       30 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// call makes a request and reads the mailbox's own answer into into: 200 with an object of these fields.
// Anything else, a proxy's page with a status of success, is an error: a delivery or an ack counts only
// when the mailbox said so.
func (c *Client) call(ctx context.Context, method, path string, body, into any, fields ...string) error {
	var sent io.Reader
	if body != nil {
		var written bytes.Buffer
		encoder := json.NewEncoder(&written)
		encoder.SetEscapeHTML(false)
		if err := encoder.Encode(body); err != nil {
			return fmt.Errorf("mailbox: writing the request: %w", err)
		}
		sent = &written
	}
	request, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, sent)
	if err != nil {
		return fmt.Errorf("mailbox: %w", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if c.Token != "" {
		request.Header.Set(tokenHeader, c.Token)
	}
	client := c.HTTP
	if client == nil {
		client = defaultHTTP
	}
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("mailbox: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		said, _ := io.ReadAll(io.LimitReader(response.Body, 2000))
		return &StatusError{Status: response.StatusCode, Body: string(said)}
	}
	answer, err := io.ReadAll(io.LimitReader(response.Body, maxAnswer))
	if err != nil {
		return fmt.Errorf("mailbox: reading its answer: %w", err)
	}
	var given map[string]json.RawMessage
	if err := json.Unmarshal(answer, &given); err != nil {
		return fmt.Errorf("mailbox: 200 without the mailbox's answer: %w", err)
	}
	for _, field := range fields {
		if value, ok := given[field]; !ok || string(value) == "null" {
			return fmt.Errorf("mailbox: 200 without the mailbox's answer: it has no `%s`", field)
		}
	}
	if err := json.Unmarshal(answer, into); err != nil {
		return fmt.Errorf("mailbox: its answer doesn't read: %w", err)
	}
	return nil
}

func orNull(data json.RawMessage) json.RawMessage {
	if len(data) == 0 {
		return json.RawMessage("null")
	}
	return data
}

func orNone(text string) *string {
	if text == "" {
		return nil
	}
	return &text
}

func orEmpty(ids []string) []string {
	if ids == nil {
		return []string{}
	}
	return ids
}
