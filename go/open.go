package schedr

import (
	"errors"
	"fmt"
	"slices"
)

// Unverified is why an envelope's origin isn't proven.
type Unverified string

// Why an envelope isn't verified.
const (
	// Unsigned: no signature, or no federation, sender, postman or key named.
	Unsigned Unverified = "unsigned"
	// UnknownKey: its key is no trusted peer's.
	UnknownKey Unverified = "unknown_key"
	// BadSignature: the signature doesn't match.
	BadSignature Unverified = "bad_signature"
	// OtherFederation: a trusted peer's key signed as another federation than its own.
	OtherFederation Unverified = "other_federation"
)

// UnverifiedError is a Parcel topic's item whose origin isn't proven: drop it, only verified ones are
// anything.
type UnverifiedError struct {
	Why Unverified
}

// Error says why.
func (e *UnverifiedError) Error() string { return "schedr: not verified: " + string(e.Why) }

// UnknownKindError is a verified item of a kind this package doesn't know, a newer schedr's: drop it.
type UnknownKindError struct {
	Kind string
}

// Error names the kind.
func (e *UnknownKindError) Error() string {
	return fmt.Sprintf("schedr: an item of a kind not known here: %q", e.Kind)
}

// MalformedError is something that isn't what its topic carries: drop it.
type MalformedError struct {
	Err error
}

// Error says what is wrong.
func (e *MalformedError) Error() string { return "schedr: malformed: " + e.Err.Error() }

// Unwrap gives the cause.
func (e *MalformedError) Unwrap() error { return e.Err }

var (
	// ErrOwn is what the reader's own postman published, read back: drop it.
	ErrOwn = errors.New("schedr: published by this postman itself")
	// ErrMisplaced is something on another topic than its own: a message where its name isn't
	// published, an item elsewhere than on its addressee's Parcel topic. Drop it: who may write to one
	// topic may not be allowed to write to the other.
	ErrMisplaced = errors.New("schedr: on another topic than its own")
)

// Peer is another federation trusted by its postmen's keys. Its name is its federation, the only one
// its keys sign as.
type Peer struct {
	Name string
	// Keys are one or more, for changing one without a gap.
	Keys []PublicKey
}

type trusted struct {
	federation string
	key        PublicKey
}

// Reader opens what a postman of a federation reads on a bus, trusting some peers.
type Reader struct {
	topics     Topics
	federation string
	postman    string
	ownKeyID   string
	keys       map[string][]trusted
}

// NewReader is a reader for a postman of federation with the id postman, on a bus naming its topics so (a
// program on two buses has a reader for each). Its own key, if it has one, is trusted for its
// federation, and tells what it published itself.
func NewReader(topics Topics, federation, postman string, own *PublicKey, peers []Peer) (*Reader, error) {
	if !topics.set {
		return nil, errors.New("schedr: a reader needs its bus's topics: KafkaTopics or RabbitMQTopics")
	}
	if !isName(federation) || !isName(postman) {
		return nil, fmt.Errorf("schedr: the federation %q and the postman %q are names of ASCII "+
			"letters, digits, `-` and `_`", federation, postman)
	}
	reader := &Reader{topics: topics, federation: federation, postman: postman, keys: map[string][]trusted{}}
	if own != nil {
		reader.ownKeyID = own.ID()
		peers = append(slices.Clone(peers), Peer{Name: federation, Keys: []PublicKey{*own}})
	}
	for _, peer := range peers {
		if !isName(peer.Name) {
			return nil, fmt.Errorf("schedr: the peer %q isn't a federation's name", peer.Name)
		}
		for _, key := range peer.Keys {
			id := key.ID()
			reader.keys[id] = append(reader.keys[id], trusted{federation: peer.Name, key: key})
		}
	}
	return reader, nil
}

// OpenedMessage is a message read on a bus.
type OpenedMessage struct {
	Message
	// From is the deployment that sent it, proven by its signature; the zero Address when it isn't.
	From Address
	// Own says it is of the reader's own federation, another postman's.
	Own bool
	// Unverified is why its sender isn't proven; empty when it is. An unverified message is a
	// message all the same: whether to take one is its listener's choice.
	Unverified Unverified
}

// OpenMessage opens a message. Its error is [ErrOwn], [ErrMisplaced] or a [*MalformedError]: drop it.
func (r *Reader) OpenMessage(envelope *Envelope) (*OpenedMessage, error) {
	if r.topics.reserved(envelope.Topic) {
		return nil, ErrMisplaced
	}
	why := r.verify(envelope)
	if why == "" && r.published(envelope) {
		return nil, ErrOwn
	}
	message, err := readMessage(envelope.Payload)
	if err != nil {
		return nil, &MalformedError{Err: err}
	}
	// What a deployment refuses to store, its names and keys going into logs and IDs.
	if err := firstError(checkUUID("its ID", message.ID), checkDotted("event name", message.Name),
		checkKey(message.Key)); err != nil {
		return nil, &MalformedError{Err: err}
	}
	if r.topics.Message(message.Name) != envelope.Topic {
		return nil, ErrMisplaced
	}
	opened := &OpenedMessage{Message: *message, Unverified: why}
	if why == "" {
		opened.From = origin(envelope)
		if err := opened.From.Validate(); err != nil {
			return nil, &MalformedError{Err: err}
		}
		opened.Own = opened.From.Federation == r.federation
	}
	return opened, nil
}

// OpenedItem is a verified item read on a federation's Parcel topic.
type OpenedItem struct {
	// Item is a [*Parcel], [*Reply], [*Probe] or [*Receipt].
	Item Item
	// From is the deployment that sent it, or said the receipt, proven by its signature.
	From Address
	// Postman is the postman that published it.
	Postman string
	// Own says it is of the reader's own federation, another postman's.
	Own bool
}

// OpenItem opens an item read on the reader's federation's Parcel topic. Its error is [ErrOwn],
// [ErrMisplaced], an [*UnverifiedError], an [*UnknownKindError] or a [*MalformedError]: drop it
// whichever it is, its sender repeats what matters.
func (r *Reader) OpenItem(envelope *Envelope) (*OpenedItem, error) {
	if envelope.Topic != r.topics.Parcels(r.federation) {
		return nil, ErrMisplaced
	}
	if why := r.verify(envelope); why != "" {
		return nil, &UnverifiedError{Why: why}
	}
	if r.published(envelope) {
		return nil, ErrOwn
	}
	kind, ok := envelope.Headers[HeaderKind]
	if !ok {
		return nil, &MalformedError{Err: errors.New("it has no kind")}
	}
	switch Kind(kind) {
	case KindParcel, KindReply, KindProbe, KindReceipt:
	default:
		return nil, &UnknownKindError{Kind: kind}
	}
	item, err := readItem(Kind(kind), envelope.Payload)
	if err != nil {
		return nil, &MalformedError{Err: err}
	}
	if item.To().Federation != r.federation {
		return nil, ErrMisplaced
	}
	// A receipt is kept with who said it.
	if postman := envelope.Headers[HeaderPostman]; Kind(kind) == KindReceipt && !isName(postman) {
		return nil, &MalformedError{Err: fmt.Errorf("its postman %q isn't a name", postman)}
	}
	from := origin(envelope)
	if err := from.Validate(); err != nil {
		return nil, &MalformedError{Err: err}
	}
	return &OpenedItem{
		Item:    item,
		From:    from,
		Postman: envelope.Headers[HeaderPostman],
		Own:     from.Federation == r.federation,
	}, nil
}

func origin(envelope *Envelope) Address {
	return Address{Federation: envelope.Headers[HeaderFederation], Sender: envelope.Headers[HeaderSender]}
}

// published says whether a verified envelope is this postman's own: by its key and its id, as
// another postman may share the key.
func (r *Reader) published(envelope *Envelope) bool {
	return r.ownKeyID != "" && envelope.Headers[HeaderKeyID] == r.ownKeyID &&
		envelope.Headers[HeaderPostman] == r.postman
}

// verify says why an envelope isn't verified, empty when it is: signed for its topic by a key a peer
// lists, as that peer's own federation.
func (r *Reader) verify(envelope *Envelope) Unverified {
	for _, name := range []string{HeaderFederation, HeaderSender, HeaderPostman, HeaderKeyID, HeaderSignature} {
		if _, ok := envelope.Headers[name]; !ok {
			return Unsigned
		}
	}
	known := r.keys[envelope.Headers[HeaderKeyID]]
	if len(known) == 0 {
		return UnknownKey
	}
	signature, err := decode64(envelope.Headers[HeaderSignature])
	if err != nil {
		return BadSignature
	}
	signed := envelope.SignedBytes()
	why := BadSignature
	for _, peer := range known {
		if !peer.key.verifies(signed, signature) {
			continue
		}
		if peer.federation == envelope.Headers[HeaderFederation] {
			return ""
		}
		why = OtherFederation
	}
	return why
}
