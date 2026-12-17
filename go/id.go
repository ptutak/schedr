package schedr

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"time"
)

// NewID is a new UUID (version 7: those made in a later millisecond sort later), for a message's or a Parcel's ID.
func NewID() string {
	var id [16]byte
	// Never fails: crypto/rand ends the program if the system has no randomness.
	_, _ = rand.Read(id[6:])
	var millis [8]byte
	binary.BigEndian.PutUint64(millis[:], uint64(time.Now().UnixMilli()))
	copy(id[:6], millis[2:])
	return uuidText(id, 7)
}

// Sending is where a Parcel is sent from: what schedr computes its ID from, so that a retry sends
// the same Parcel under the same ID and its depot drops the repeat. A program of its own names its
// own work so: Run what is retried as one, Task and MapIndex a part of it.
type Sending struct {
	Run      string
	Task     string
	MapIndex int32
	// Cleanup says the task's cleanup sends it, counted apart from the task.
	Cleanup bool
}

// ParcelID is the ID of the only Parcel sent from there, as a `Parcel` node's.
func (s Sending) ParcelID() string {
	return s.hash([]byte("node"))
}

// ParcelIDForKey is the ID of the Parcel sent from there with this key of its author's.
func (s Sending) ParcelIDForKey(key string) string {
	return s.hash([]byte(s.by() + "\x00key\x00" + key + "\x00"))
}

// ParcelIDForContent is the ID of a Parcel sent from there without a key: by its content, as the
// sender writes it, and how many of the same content were sent before it, from 0.
func (s Sending) ParcelIDForContent(content []byte, before uint32) string {
	by := append([]byte(s.by()+"\x00content\x00"), content...)
	by = append(by, 0)
	return s.hash(binary.BigEndian.AppendUint32(by, before))
}

func (s Sending) by() string {
	if s.Cleanup {
		return "cleanup"
	}
	return "code"
}

func (s Sending) hash(by []byte) string {
	parts := []byte("schedr parcel id 2\x00" + s.Run + "\x00" + s.Task + "\x00")
	parts = binary.BigEndian.AppendUint32(parts, uint32(s.MapIndex))
	digest := sha256.Sum256(append(parts, by...))
	return uuidText([16]byte(digest[:16]), 8)
}

func uuidText(id [16]byte, version byte) string {
	id[6] = id[6]&0x0f | version<<4
	id[8] = id[8]&0x3f | 0x80
	text := hex.EncodeToString(id[:])
	return text[:8] + "-" + text[8:12] + "-" + text[12:16] + "-" + text[16:20] + "-" + text[20:]
}
