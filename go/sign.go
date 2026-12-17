package schedr

import (
	"encoding/base64"
	"errors"
	"fmt"
)

// Signer makes envelopes as a federation's postman: what it publishes is signed with its key, which
// the other federations' postmen list as this federation's.
type Signer struct {
	// Key signs.
	Key *Key
	// Federation is the one it signs for, the only one its key is trusted for.
	Federation string
	// Postman is its id, shared by its copies, told apart from the federation's other postmen.
	Postman string
	// Topics names where each thing goes on the bus: a program on two buses has a signer for each.
	Topics Topics
	// MaxData is the most bytes of data it sends, [MaxDataSize] for 0.
	MaxData int
}

// SealMessage is the message from the deployment named sender, signed for its name's topic. A message that
// isn't one schedr takes is refused ([Message.Validate]).
func (s *Signer) SealMessage(sender string, message *Message) (*Envelope, error) {
	if err := message.Validate(s.MaxData); err != nil {
		return nil, err
	}
	payload, err := message.payload()
	if err != nil {
		return nil, fmt.Errorf("schedr: writing the message: %w", err)
	}
	return s.seal(sender, s.Topics.Message(message.Name), message.Key, payload, "")
}

// SealItem is the item from the deployment named sender, signed for the Parcel topic of the federation it
// goes to. One that isn't what schedr takes is refused ([Item.Validate]).
func (s *Signer) SealItem(sender string, item Item) (*Envelope, error) {
	if err := item.Validate(s.MaxData); err != nil {
		return nil, err
	}
	payload, err := item.payload()
	if err != nil {
		return nil, fmt.Errorf("schedr: writing the %s: %w", item.Kind(), err)
	}
	return s.seal(sender, s.Topics.Parcels(item.To().Federation), item.About(), payload, item.Kind())
}

func (s *Signer) seal(sender, topic, key string, payload []byte, kind Kind) (*Envelope, error) {
	switch {
	case s.Key == nil || s.Key.private == nil:
		return nil, errors.New("schedr: the signer has no key")
	case !s.Topics.set:
		return nil, errors.New("schedr: the signer has no Topics: KafkaTopics or RabbitMQTopics")
	case !isName(s.Federation), !isName(sender), !isName(s.Postman):
		return nil, fmt.Errorf("schedr: the federation %q, the sender %q and the postman %q are names "+
			"of ASCII letters, digits, `-` and `_`", s.Federation, sender, s.Postman)
	case len(topic) > MaxTopicLength:
		return nil, fmt.Errorf("schedr: the topic %q is over %d characters", topic, MaxTopicLength)
	}
	envelope := &Envelope{Topic: topic, Key: key, Payload: payload, Headers: map[string]string{
		HeaderFederation: s.Federation,
		HeaderSender:     sender,
		HeaderPostman:    s.Postman,
		HeaderKeyID:      s.Key.Public().ID(),
	}}
	if kind != "" {
		envelope.Headers[HeaderKind] = string(kind)
	}
	signature := s.Key.sign(envelope.SignedBytes())
	envelope.Headers[HeaderSignature] = base64.StdEncoding.EncodeToString(signature)
	return envelope, nil
}
