// Package kafka carries schedr's envelopes over Kafka, as schedr-postman does: each header a record
// header, the payload the record's value, its offset committed once it and all before it were handled.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	schedr "github.com/ptutak/schedr/go"
	"github.com/ptutak/schedr/go/bus"
)

// Config says which Kafka and what to read there.
type Config struct {
	// Brokers are some of its brokers, host:port.
	Brokers []string
	// Topics are those to read, schedr.Topics.Parcels among them for a federation's Parcels; none to
	// only publish.
	Topics []string
	// Group is the consumer group to read them in (schedr.Topics.Reader), shared by a program's copies.
	// A new one starts at each topic's end, as a postman's does (Parcels repeat), and from there on at
	// what it hasn't handled.
	Group string
	// Options go to the client after this package's own, so they win: TLS, SASL, another start.
	Options []kgo.Opt
}

// Bus is a Kafka bus.
type Bus struct {
	client *kgo.Client
	reads  bool

	mu   sync.Mutex
	open map[partition]*offsets
	// starts are where the group starts partitions it never committed, to be committed before
	// anything else: else it would start past what it read and didn't handle, if it ended now.
	starts map[partition]int64
	// reading and committing hold one token each: reads go one after another, and commits, a later one
	// never back behind an earlier. No partition is taken away while what was read of it is noted
	// (kgo.BlockRebalanceOnPoll) or while a commit is on its way (gone waits its turn): what open holds
	// is this copy's.
	reading    chan struct{}
	committing chan struct{}
	// waiting was read and isn't handed over yet: its partition's start isn't committed.
	waiting []bus.Received
}

var _ bus.Bus = (*Bus)(nil)

type partition struct {
	topic string
	id    int32
}

// offsets are a partition's read and not handled yet, and the offset after the last one read.
type offsets struct {
	open map[int64]struct{}
	next int64
	// epoch is the leader's as the last was read.
	epoch int32
	// committed is the offset last committed.
	committed int64
}

type handle struct {
	partition partition
	offset    int64
	// of tells a partition read again after it was another copy's for a while from the one before.
	of *offsets
}

// New is a bus on Config's Kafka. It connects as it is used: an unreachable broker is Publish's or
// Read's error.
func New(config Config) (*Bus, error) {
	if len(config.Topics) > 0 && config.Group == "" {
		return nil, errors.New("kafka: reading topics needs a Group")
	}
	b := &Bus{
		reads: len(config.Topics) > 0, open: map[partition]*offsets{}, starts: map[partition]int64{},
		reading: make(chan struct{}, 1), committing: make(chan struct{}, 1),
	}
	options := []kgo.Opt{
		kgo.SeedBrokers(config.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
	}
	if b.reads {
		options = append(options,
			kgo.ConsumerGroup(config.Group),
			kgo.ConsumeTopics(config.Topics...),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
			kgo.DisableAutoCommit(),
			kgo.AdjustFetchOffsetsFn(b.started),
			kgo.BlockRebalanceOnPoll(),
			kgo.OnPartitionsRevoked(b.gone),
			kgo.OnPartitionsLost(b.gone),
		)
	}
	client, err := kgo.NewClient(append(options, config.Options...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka: %w", err)
	}
	b.client = client
	return b, nil
}

// gone forgets what was read of partitions now another copy's: it reads again what wasn't committed. It
// is called before they are given away, so a commit on its way ends first: sent later, it could take the
// other copy's back.
func (b *Bus) gone(ctx context.Context, _ *kgo.Client, partitions map[string][]int32) {
	if turn(ctx, b.committing) == nil {
		defer done(b.committing)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for topic, ids := range partitions {
		for _, id := range ids {
			delete(b.open, partition{topic, id})
			delete(b.starts, partition{topic, id})
		}
	}
}

// atEnd is the offset that stands for a partition's end: what a group with none committed is given.
const atEnd = -1

// started finds where the partitions given to this copy with nothing committed end now, for the group to
// start there: a later reader of the group starts where this one did, not at a later end.
func (b *Bus) started(ctx context.Context, given map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	request.ReplicaID = -1
	for name, partitions := range given {
		topic := kmsg.NewListOffsetsRequestTopic()
		topic.Topic = name
		for id, offset := range partitions {
			if offset.EpochOffset().Offset != atEnd {
				continue
			}
			asked := kmsg.NewListOffsetsRequestTopicPartition()
			asked.Partition, asked.Timestamp = id, atEnd
			topic.Partitions = append(topic.Partitions, asked)
		}
		if len(topic.Partitions) > 0 {
			request.Topics = append(request.Topics, topic)
		}
	}
	if len(request.Topics) == 0 {
		return given, nil
	}
	for _, shard := range b.client.RequestSharded(ctx, request) {
		if shard.Err != nil {
			return nil, fmt.Errorf("kafka: finding where its topics end: %w", shard.Err)
		}
		for _, topic := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
			for _, found := range topic.Partitions {
				if err := kerr.ErrorForCode(found.ErrorCode); err != nil {
					return nil, fmt.Errorf("kafka: finding where %s/%d ends: %w", topic.Topic, found.Partition, err)
				}
				given[topic.Topic][found.Partition] = kgo.NewOffset().At(found.Offset)
				b.mu.Lock()
				b.starts[partition{topic.Topic, found.Partition}] = found.Offset
				b.mu.Unlock()
			}
		}
	}
	return given, nil
}

// turn waits for a token, given back by done, or for the context to end.
func turn(ctx context.Context, token chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case token <- struct{}{}:
		return nil
	}
}

func done(token chan struct{}) { <-token }

// commitStarts commits where the group starts what it never committed.
func (b *Bus) commitStarts(ctx context.Context) error {
	b.mu.Lock()
	none := len(b.starts) == 0
	b.mu.Unlock()
	if none {
		return nil
	}
	if err := turn(ctx, b.committing); err != nil {
		return err
	}
	defer done(b.committing)
	commit := map[string]map[int32]kgo.EpochOffset{}
	b.mu.Lock()
	for at, offset := range b.starts {
		add(commit, at, kgo.EpochOffset{Epoch: -1, Offset: offset})
	}
	b.mu.Unlock()
	if len(commit) == 0 {
		return nil
	}
	if err := b.commit(ctx, commit); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for topic, partitions := range commit {
		for id, kept := range partitions {
			// Given anew meanwhile, it has a start of its own.
			if at := (partition{topic, id}); b.starts[at] == kept.Offset {
				delete(b.starts, at)
			}
		}
	}
	return nil
}

func add(commit map[string]map[int32]kgo.EpochOffset, at partition, offset kgo.EpochOffset) {
	if commit[at.topic] == nil {
		commit[at.topic] = map[int32]kgo.EpochOffset{}
	}
	commit[at.topic][at.id] = offset
}

func (b *Bus) commit(ctx context.Context, offsets map[string]map[int32]kgo.EpochOffset) error {
	// The answer comes before CommitOffsetsSync returns.
	var refused error
	b.client.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, answer *kmsg.OffsetCommitResponse, err error) {
		refused = commitError(answer, err)
	})
	if refused != nil {
		return fmt.Errorf("kafka: committing: %w", refused)
	}
	return nil
}

// Publish puts each on its topic, in order, acknowledged by every in-sync replica.
func (b *Bus) Publish(ctx context.Context, envelopes ...*schedr.Envelope) error {
	records := make([]*kgo.Record, len(envelopes))
	for i, envelope := range envelopes {
		record := &kgo.Record{Topic: envelope.Topic, Key: []byte(envelope.Key), Value: envelope.Payload}
		for _, name := range slices.Sorted(maps.Keys(envelope.Headers)) {
			value := []byte(envelope.Headers[name])
			record.Headers = append(record.Headers, kgo.RecordHeader{Key: name, Value: value})
		}
		records[i] = record
	}
	for _, result := range b.client.ProduceSync(ctx, records...) {
		if result.Err != nil {
			return fmt.Errorf("kafka: publishing on %s: %w", result.Record.Topic, result.Err)
		}
	}
	return nil
}

// Read gives what the topics hold next.
func (b *Bus) Read(ctx context.Context, most int) ([]bus.Received, error) {
	if !b.reads {
		return nil, errors.New("kafka: this bus reads no topics")
	}
	if most <= 0 {
		return nil, nil
	}
	if err := turn(ctx, b.reading); err != nil {
		return nil, err
	}
	defer done(b.reading)
	b.mu.Lock()
	kept := len(b.waiting)
	b.mu.Unlock()
	var failed error
	if kept == 0 {
		failed = b.poll(ctx, most)
	}
	// Before anything is handed over: were this copy to end now, the next one starts where it did.
	if err := b.commitStarts(ctx); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var received []bus.Received
	for len(b.waiting) > 0 && len(received) < most {
		if one := b.waiting[0]; b.holds(one.Handle.(handle)) {
			received = append(received, one)
		}
		b.waiting = b.waiting[1:]
	}
	if len(received) > 0 {
		// What failed beside them fails again on the next read.
		return received, nil
	}
	return nil, failed
}

// holds says whether what was read is of a partition still this copy's. A partition gone meanwhile is its
// new reader's, who reads it again.
func (b *Bus) holds(one handle) bool { return b.open[one.partition] == one.of }

// poll reads into waiting.
func (b *Bus) poll(ctx context.Context, most int) error {
	fetches := b.client.PollRecords(ctx, most)
	defer b.client.AllowRebalance()
	b.mu.Lock()
	defer b.mu.Unlock()
	fetches.EachRecord(func(record *kgo.Record) {
		at := partition{record.Topic, record.Partition}
		state := b.open[at]
		if state == nil {
			state = &offsets{open: map[int64]struct{}{}, committed: record.Offset}
			b.open[at] = state
		}
		state.open[record.Offset] = struct{}{}
		state.next, state.epoch = record.Offset+1, record.LeaderEpoch
		envelope := &schedr.Envelope{
			Topic: record.Topic, Key: string(record.Key), Payload: record.Value, Headers: map[string]string{},
		}
		for _, header := range record.Headers {
			if strings.HasPrefix(header.Key, "schedr-") {
				envelope.Headers[header.Key] = string(header.Value)
			}
		}
		b.waiting = append(b.waiting, bus.Received{Envelope: envelope, Handle: handle{at, record.Offset, state}})
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := fetches.Err0(); err != nil {
		return fmt.Errorf("kafka: reading: %w", err)
	}
	for _, failed := range fetches.Errors() {
		return fmt.Errorf("kafka: reading %s: %w", failed.Topic, failed.Err)
	}
	return nil
}

// Done commits each partition up to the first record not handled yet.
func (b *Bus) Done(ctx context.Context, received ...bus.Received) error {
	if err := b.commitStarts(ctx); err != nil {
		return err
	}
	if err := turn(ctx, b.committing); err != nil {
		return err
	}
	defer done(b.committing)
	commit := map[string]map[int32]kgo.EpochOffset{}
	b.mu.Lock()
	touched := map[partition]*offsets{}
	for _, one := range received {
		handle, ok := one.Handle.(handle)
		if !ok || !b.holds(handle) {
			continue
		}
		delete(handle.of.open, handle.offset)
		touched[handle.partition] = handle.of
	}
	for at, state := range touched {
		until := state.next
		for offset := range state.open {
			until = min(until, offset)
		}
		if until <= state.committed {
			continue
		}
		add(commit, at, kgo.EpochOffset{Epoch: state.epoch, Offset: until})
	}
	b.mu.Unlock()
	if len(commit) == 0 {
		return nil
	}
	if err := b.commit(ctx, commit); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for at, state := range touched {
		if until, ok := commit[at.topic][at.id]; ok {
			state.committed = max(state.committed, until.Offset)
		}
	}
	return nil
}

// Close leaves the group and the cluster.
func (b *Bus) Close() error {
	b.client.CloseAllowingRebalance()
	return nil
}
