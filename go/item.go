package schedr

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Message is an event sent to other deployments: whoever listens to its name takes it, nobody
// answers it.
type Message struct {
	// ID is its envelope's, a UUID ([NewID]): one sent or read again is dropped by it.
	ID string
	// Name is its event's, such as `orders.paid`.
	Name string
	// Key is its event's: a DAG waiting for the name starts one run per key.
	Key string
	// Data is its event's data, any JSON; none is null.
	Data json.RawMessage
	// At is when its event happened.
	At time.Time
	// Annotations are for the programs carrying it: a receiving postman drops them.
	Annotations map[string]string
}

type messageJSON struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Key         string            `json:"key"`
	Data        json.RawMessage   `json:"data"`
	At          string            `json:"at"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// Validate says what is wrong with the message, if anything; maxData is the most bytes of its data,
// [MaxDataSize] for 0.
func (m *Message) Validate(maxData int) error {
	if err := checkUUID("the message's ID", m.ID); err != nil {
		return err
	}
	return errors.Join(checkDotted("event name", m.Name), checkKey(m.Key), CheckData(m.Data, maxData),
		CheckAnnotations(m.Annotations), checkTime("at", m.At))
}

func (m *Message) payload() ([]byte, error) {
	return encode(messageJSON{m.ID, m.Name, m.Key, orNull(m.Data), written(m.At), m.Annotations})
}

func readMessage(payload []byte) (*Message, error) {
	f, err := readFields(payload)
	if err != nil {
		return nil, err
	}
	m := &Message{Annotations: f.annotations()}
	err = firstError(f.data(&m.Data, false), f.uuid("id", &m.ID, true), f.text("name", &m.Name), f.text("key", &m.Key), f.time("at", &m.At))
	if err != nil {
		return nil, err
	}
	return m, nil
}

// Kind says what a Parcel topic's item is.
type Kind string

// The kinds of item this package knows. One of another kind is a newer schedr's
// ([UnknownKindError]).
const (
	KindParcel  Kind = "parcel"
	KindReply   Kind = "reply"
	KindProbe   Kind = "probe"
	KindReceipt Kind = "receipt"
)

// Item is what a federation's Parcel topic carries: a [Parcel], a [Reply], a [Probe] or a [Receipt].
type Item interface {
	// Kind is what it is.
	Kind() Kind
	// To is the deployment it is for.
	To() Address
	// About is the ID of the Parcel it is, or is about: what its bus keeps it in order by.
	About() string
	// Validate says what is wrong with it, if anything; maxData is the most bytes of its data,
	// [MaxDataSize] for 0.
	Validate(maxData int) error

	payload() ([]byte, error)
}

// Parcel is data sent to one depot of one deployment. Its sender repeats it, the ID the same, until
// the receipt it waits for comes, or its deadline passes.
type Parcel struct {
	// ID is a UUID ([NewID], or [Sending]'s for one a retry must send again alike).
	ID string
	// Addressee is the deployment it goes to.
	Addressee Address
	// Depot is the depot there.
	Depot string
	// Key is the author's own, if any: readers can select by it.
	Key string
	// InReplyTo is the ID of a Parcel it refers to, if any.
	InReplyTo string
	// Data is any JSON; none is null.
	Data json.RawMessage
	// Deadline is when its sender stops repeating it.
	Deadline time.Time
	// Annotations are for the programs carrying it: a receiving postman drops them.
	Annotations map[string]string
}

// Reply is a Parcel answering another: it goes to the reply box of the run that sent that one.
type Reply struct {
	ID string
	// Addressee is the answered Parcel's sender.
	Addressee Address
	// InReplyTo is the answered Parcel's ID.
	InReplyTo   string
	Key         string
	Data        json.RawMessage
	Deadline    time.Time
	Annotations map[string]string
}

// Probe asks what became of a Parcel already delivered: its ID, no data.
type Probe struct {
	ID        string
	Addressee Address
	Deadline  time.Time
}

// Receipt is what came of a Parcel, sent back to its sender: a state of it, or a hint
// ([Said.State] tells them apart).
type Receipt struct {
	ParcelID string
	// Addressee is the Parcel's sender: where the receipt goes.
	Addressee Address
	Said      Said
	// Reason is why, for an expired or refused Parcel or a hint.
	Reason string
	// DAG names the reader whose copy it is about; none for the Parcel's own state or a hint.
	DAG string
	// At is when it was said.
	At time.Time
}

// Kind is [KindParcel].
func (*Parcel) Kind() Kind { return KindParcel }

// Kind is [KindReply].
func (*Reply) Kind() Kind { return KindReply }

// Kind is [KindProbe].
func (*Probe) Kind() Kind { return KindProbe }

// Kind is [KindReceipt].
func (*Receipt) Kind() Kind { return KindReceipt }

// To is its addressee.
func (p *Parcel) To() Address { return p.Addressee }

// To is its addressee.
func (r *Reply) To() Address { return r.Addressee }

// To is its addressee.
func (p *Probe) To() Address { return p.Addressee }

// To is its addressee.
func (r *Receipt) To() Address { return r.Addressee }

// About is its ID.
func (p *Parcel) About() string { return p.ID }

// About is its ID.
func (r *Reply) About() string { return r.ID }

// About is the ID of the Parcel it asks about.
func (p *Probe) About() string { return p.ID }

// About is the ID of the Parcel it is about.
func (r *Receipt) About() string { return r.ParcelID }

// Validate says what is wrong with the Parcel, if anything.
func (p *Parcel) Validate(maxData int) error {
	var refers error
	if p.InReplyTo != "" {
		refers = checkUUID("the Parcel it refers to", p.InReplyTo)
	}
	return errors.Join(checkUUID("the Parcel's ID", p.ID), p.Addressee.Validate(),
		checkDotted("depot", p.Depot), checkOptionalKey(p.Key), refers, CheckData(p.Data, maxData),
		CheckAnnotations(p.Annotations), checkTime("deadline", p.Deadline))
}

// Validate says what is wrong with the reply, if anything.
func (r *Reply) Validate(maxData int) error {
	return errors.Join(checkUUID("the reply's ID", r.ID), r.Addressee.Validate(),
		checkUUID("the Parcel it answers", r.InReplyTo), checkOptionalKey(r.Key),
		CheckData(r.Data, maxData), CheckAnnotations(r.Annotations), checkTime("deadline", r.Deadline))
}

// Validate says what is wrong with the probe, if anything.
func (p *Probe) Validate(int) error {
	return errors.Join(checkUUID("the Parcel's ID", p.ID), p.Addressee.Validate(),
		checkTime("deadline", p.Deadline))
}

// Validate says what is wrong with the receipt, if anything.
func (r *Receipt) Validate(int) error {
	dag := checkPrintable("DAG", r.DAG)
	// A word not known here may be a copy's: what it says is kept as a hint.
	if _, known := r.Said.State(); (known || r.Said.hints()) && r.DAG != "" && !r.Said.ofACopy() {
		dag = fmt.Errorf("schedr: a receipt names a DAG only for its copy's %s, %s or %s, not %s",
			SaidRead, SaidExpired, SaidRefused, r.Said)
	}
	return errors.Join(checkUUID("the Parcel's ID", r.ParcelID), r.Addressee.Validate(),
		r.Said.validate(), CheckReason(r.Reason), dag, checkTime("at", r.At))
}

// The fields in schedr's own order, so that one thing has one payload.
type sentJSON struct {
	Kind         Kind              `json:"kind"`
	ID           string            `json:"id"`
	ToFederation string            `json:"to_federation"`
	ToSender     string            `json:"to_sender"`
	Depot        string            `json:"depot,omitempty"`
	Key          string            `json:"key,omitempty"`
	InReplyTo    string            `json:"in_reply_to,omitempty"`
	Data         json.RawMessage   `json:"data"`
	Deadline     string            `json:"deadline"`
	Annotations  map[string]string `json:"annotations,omitempty"`
}

type replyJSON struct {
	Kind         Kind              `json:"kind"`
	ID           string            `json:"id"`
	ToFederation string            `json:"to_federation"`
	ToSender     string            `json:"to_sender"`
	InReplyTo    string            `json:"in_reply_to"`
	Key          string            `json:"key,omitempty"`
	Data         json.RawMessage   `json:"data"`
	Deadline     string            `json:"deadline"`
	Annotations  map[string]string `json:"annotations,omitempty"`
}

type probeJSON struct {
	Kind         Kind   `json:"kind"`
	ID           string `json:"id"`
	ToFederation string `json:"to_federation"`
	ToSender     string `json:"to_sender"`
	Deadline     string `json:"deadline"`
}

type receiptJSON struct {
	Kind         Kind   `json:"kind"`
	ParcelID     string `json:"parcel_id"`
	ToFederation string `json:"to_federation"`
	ToSender     string `json:"to_sender"`
	Said         Said   `json:"said"`
	Reason       string `json:"reason,omitempty"`
	DAG          string `json:"dag,omitempty"`
	At           string `json:"at"`
}

func (p *Parcel) payload() ([]byte, error) {
	return encode(sentJSON{p.Kind(), p.ID, p.Addressee.Federation, p.Addressee.Sender, p.Depot, p.Key,
		p.InReplyTo, orNull(p.Data), written(p.Deadline), p.Annotations})
}

func (r *Reply) payload() ([]byte, error) {
	return encode(replyJSON{r.Kind(), r.ID, r.Addressee.Federation, r.Addressee.Sender, r.InReplyTo,
		r.Key, orNull(r.Data), written(r.Deadline), r.Annotations})
}

func (p *Probe) payload() ([]byte, error) {
	return encode(probeJSON{p.Kind(), p.ID, p.Addressee.Federation, p.Addressee.Sender, written(p.Deadline)})
}

func (r *Receipt) payload() ([]byte, error) {
	return encode(receiptJSON{r.Kind(), r.ParcelID, r.Addressee.Federation, r.Addressee.Sender, r.Said,
		r.Reason, r.DAG, written(r.At)})
}

// readItem reads an item's payload, its kind already known to be one of ours.
func readItem(kind Kind, payload []byte) (Item, error) {
	f, err := readFields(payload)
	if err != nil {
		return nil, err
	}
	var says string
	var to Address
	err = firstError(f.text("kind", &says), f.text("to_federation", &to.Federation),
		f.text("to_sender", &to.Sender))
	if err != nil {
		return nil, err
	}
	if says != string(kind) {
		return nil, fmt.Errorf("its signed kind `%s` isn't its payload's `%s`", kind, says)
	}
	switch kind {
	case KindParcel:
		p := &Parcel{Addressee: to, Annotations: f.annotations()}
		return p, firstError(f.uuid("id", &p.ID, true), f.text("depot", &p.Depot), f.named("key", &p.Key),
			f.uuid("in_reply_to", &p.InReplyTo, false), f.data(&p.Data, true), f.time("deadline", &p.Deadline))
	case KindReply:
		r := &Reply{Addressee: to, Annotations: f.annotations()}
		return r, firstError(f.uuid("id", &r.ID, true), f.uuid("in_reply_to", &r.InReplyTo, true),
			f.named("key", &r.Key), f.data(&r.Data, true), f.time("deadline", &r.Deadline))
	case KindProbe:
		p := &Probe{Addressee: to}
		return p, firstError(f.uuid("id", &p.ID, true), f.time("deadline", &p.Deadline))
	case KindReceipt:
		r := &Receipt{Addressee: to}
		return r, firstError(f.uuid("parcel_id", &r.ParcelID, true), f.text("said", (*string)(&r.Said)),
			f.optional("reason", &r.Reason), f.named("dag", &r.DAG), f.time("at", &r.At))
	}
	return nil, &UnknownKindError{Kind: string(kind)}
}

func firstError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func orNull(data json.RawMessage) json.RawMessage {
	if len(data) == 0 {
		return json.RawMessage("null")
	}
	return data
}

func written(at time.Time) string { return at.UTC().Format(time.RFC3339Nano) }

func checkTime(what string, at time.Time) error {
	if year := at.UTC().Year(); at.IsZero() || year < 1 || year > 9999 {
		return fmt.Errorf("schedr: `%s` isn't set to a time from the year 1 to 9999", what)
	}
	return nil
}

func checkOptionalKey(key string) error {
	if key == "" {
		return nil
	}
	return checkKey(key)
}

func checkUUID(what, text string) error {
	if !isUUID(text) {
		return fmt.Errorf("schedr: %s %q isn't a UUID", what, text)
	}
	return nil
}

// canonicalUUID is the UUID text names, as schedr writes one, whatever form it is in: upper case, with no
// hyphens, in braces, a URN. Text that isn't one stays as it is.
func canonicalUUID(text string) string {
	bare := strings.TrimPrefix(strings.ToLower(text), "urn:uuid:")
	if len(bare) == 38 && bare[0] == '{' && bare[37] == '}' {
		bare = bare[1:37]
	}
	if len(bare) == 32 && !strings.Contains(bare, "-") {
		bare = bare[:8] + "-" + bare[8:12] + "-" + bare[12:16] + "-" + bare[16:20] + "-" + bare[20:]
	}
	if isUUID(bare) {
		return bare
	}
	return text
}

// isUUID says whether text is a UUID as schedr writes one: lowercase, hyphenated.
func isUUID(text string) bool {
	if len(text) != 36 {
		return false
	}
	for i := range len(text) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if text[i] != '-' {
				return false
			}
		} else if !strings.ContainsRune("0123456789abcdef", rune(text[i])) {
			return false
		}
	}
	return true
}

// MarshalItem writes an item as it travels, for a store to keep.
func MarshalItem(item Item) ([]byte, error) { return item.payload() }

// UnmarshalItem reads what [MarshalItem] wrote.
func UnmarshalItem(payload []byte) (Item, error) {
	f, err := readFields(payload)
	if err != nil {
		return nil, &MalformedError{Err: err}
	}
	var kind string
	if err := f.text("kind", &kind); err != nil {
		return nil, &MalformedError{Err: err}
	}
	item, err := readItem(Kind(kind), payload)
	if err != nil {
		return nil, &MalformedError{Err: err}
	}
	return item, nil
}
