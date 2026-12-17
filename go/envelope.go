package schedr

import (
	"encoding/binary"
	"strings"
)

// The headers an envelope travels with, beside its payload. Their values are text; any other
// header is another program's.
const (
	// HeaderFederation names the federation it is of.
	HeaderFederation = "schedr-federation"
	// HeaderSender names the deployment that sent it.
	HeaderSender = "schedr-sender"
	// HeaderPostman names the postman that published it, its `[postman] id`.
	HeaderPostman = "schedr-postman"
	// HeaderKeyID names the signing key by its fingerprint ([PublicKey.ID]).
	HeaderKeyID = "schedr-key-id"
	// HeaderSignature holds the signature, base64.
	HeaderSignature = "schedr-signature"
	// HeaderKind says what a Parcel topic's item is: parcel, reply, probe or receipt. A message
	// has none.
	HeaderKind = "schedr-kind"
)

// MaxTopicLength is the longest topic name Kafka takes.
const MaxTopicLength = 249

// Envelope is what travels on a bus: where it is published, a payload's bytes and the schedr-* headers.
// They must reach the other side as they are: the signature covers the topic and the payload's exact
// bytes.
type Envelope struct {
	// Topic is where it is published, or where it was read: a Kafka topic or a RabbitMQ routing key.
	Topic string
	// Key keeps in order, on Kafka, what shares it: an event's key, or the Parcel's ID an item is about.
	// It isn't signed, and nothing reads it.
	Key     string
	Payload []byte
	// Headers are the schedr-* headers by name; others may be there and are ignored.
	Headers map[string]string
}

// SignedBytes is what an envelope's signature covers: its federation, its sender, its postman, its
// payload and its topic, then its kind if it has one, each
// preceded by its length as 8 bytes, big-endian. Nothing can be moved between them, nor the
// envelope published under another name.
func (e *Envelope) SignedBytes() []byte {
	parts := [][]byte{
		[]byte(e.Headers[HeaderFederation]),
		[]byte(e.Headers[HeaderSender]),
		[]byte(e.Headers[HeaderPostman]),
		e.Payload,
		[]byte(e.Topic),
	}
	if kind, ok := e.Headers[HeaderKind]; ok {
		parts = append(parts, []byte(kind))
	}
	size := 0
	for _, part := range parts {
		size += 8 + len(part)
	}
	signed := make([]byte, 0, size)
	for _, part := range parts {
		signed = binary.BigEndian.AppendUint64(signed, uint64(len(part)))
		signed = append(signed, part...)
	}
	return signed
}

// DefaultPrefix starts every topic and routing key of schedr's, unless its postmen are configured with
// another.
const DefaultPrefix = "schedr-"

// Topics is how a bus names where things are published: [KafkaTopics] or [RabbitMQTopics].
type Topics struct {
	prefix string
	// whole says a message goes by its whole name, not its first segment.
	whole bool
	set   bool
}

// KafkaTopics names topics as on Kafka: a message's is the prefix and its name's first segment
// (`orders.paid` on `schedr-orders`).
func KafkaTopics(prefix string) Topics { return Topics{prefix: prefix, set: true} }

// RabbitMQTopics names routing keys as on RabbitMQ: a message's is the prefix and its whole name.
func RabbitMQTopics(prefix string) Topics { return Topics{prefix: prefix, whole: true, set: true} }

// Message is where a message of this name is published.
func (t Topics) Message(name string) string {
	if !t.whole {
		name, _, _ = strings.Cut(name, ".")
	}
	return t.prefix + name
}

// Parcels is where the Parcels, replies, probes and receipts for a federation are published: its postmen
// read that one alone.
func (t Topics) Parcels(federation string) string { return t.prefix + ".post." + federation }

// Reader is the name a postman reads its bus under, its consumer group (Kafka) or its queue (RabbitMQ),
// shared by its copies.
func (t Topics) Reader(federation, postman string) string {
	return t.prefix + federation + "." + postman
}

// reserved says whether a topic is schedr's own, never a message's.
func (t Topics) reserved(topic string) bool {
	rest, ok := strings.CutPrefix(topic, t.prefix)
	return ok && strings.HasPrefix(rest, ".")
}
