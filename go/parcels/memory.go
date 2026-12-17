package parcels

import (
	"context"
	"slices"
	"sync"
	"time"
)

// MemorySent is a [SentStore] in memory: what it keeps ends with the program. The zero value is
// ready to use. It keeps copies: what is given to it or got from it can be changed freely.
type MemorySent struct {
	mu   sync.Mutex
	sent map[string]*Sent
}

// Add keeps sent unless one of its ID is kept.
func (m *MemorySent) Add(_ context.Context, sent *Sent) (*Sent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := sent.Item.About()
	if kept, ok := m.sent[id]; ok {
		return kept.clone(), nil
	}
	if m.sent == nil {
		m.sent = map[string]*Sent{}
	}
	m.sent[id] = sent.clone()
	return sent.clone(), nil
}

// Get is the Parcel of the ID.
func (m *MemorySent) Get(_ context.Context, id string) (*Sent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept, ok := m.sent[id]
	if !ok {
		return nil, nil
	}
	return kept.clone(), nil
}

// Update changes the Parcel of the ID.
func (m *MemorySent) Update(_ context.Context, id string, change func(*Sent)) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept, ok := m.sent[id]
	if ok {
		changed := kept.clone()
		change(changed)
		m.sent[id] = changed.clone()
	}
	return ok, nil
}

// Due is the Parcels to give out.
func (m *MemorySent) Due(_ context.Context, now time.Time, most int) ([]*Sent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var due []*Sent
	for _, sent := range m.sent {
		if !sent.NextTry.IsZero() && !sent.NextTry.After(now) {
			due = append(due, sent.clone())
		}
	}
	slices.SortFunc(due, func(a, b *Sent) int { return a.NextTry.Compare(b.NextTry) })
	return due[:min(len(due), max(most, 0))], nil
}

// Forget drops the Parcels whose deadline is before the time.
func (m *MemorySent) Forget(_ context.Context, before time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	gone := 0
	for id, sent := range m.sent {
		if sent.Deadline().Before(before) {
			delete(m.sent, id)
			gone++
		}
	}
	return gone, nil
}

// MemoryReceived is a [ReceivedStore] in memory: what it keeps ends with the program, so a repeat
// after it is new again. The zero value is ready to use. It keeps copies, as [MemorySent] does.
type MemoryReceived struct {
	mu       sync.Mutex
	received map[Key]*Received
}

// Add keeps received unless one of the key is kept.
func (m *MemoryReceived) Add(_ context.Context, key Key, received *Received) (*Received, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if kept, ok := m.received[key]; ok {
		return kept.clone(), false, nil
	}
	if m.received == nil {
		m.received = map[Key]*Received{}
	}
	m.received[key] = received.clone()
	return received.clone(), true, nil
}

// Get is the one of the key.
func (m *MemoryReceived) Get(_ context.Context, key Key) (*Received, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept, ok := m.received[key]
	if !ok {
		return nil, nil
	}
	return kept.clone(), nil
}

// Update changes the one of the key.
func (m *MemoryReceived) Update(_ context.Context, key Key, change func(*Received)) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept, ok := m.received[key]
	if ok {
		changed := kept.clone()
		change(changed)
		m.received[key] = changed.clone()
	}
	return ok, nil
}

// Forget drops those done whose KeepUntil is before the time.
func (m *MemoryReceived) Forget(_ context.Context, before time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	gone := 0
	for key, received := range m.received {
		if received.State.Final() && received.KeepUntil.Before(before) {
			delete(m.received, key)
			gone++
		}
	}
	return gone, nil
}
