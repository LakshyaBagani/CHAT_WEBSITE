// Package events sends the tasks of the logs to Kafka, and reads the topics that
// Chat needs.
package events

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	topicFailed = "failed.chat"

	// unfinishedPerLane limits the records in work, for all partitions of one
	// consumer together. 64 lanes have about the 1,000 of the contract.
	unfinishedPerLane = 16
	maxPoll           = 256
	maxFetchBytes     = 4 << 20 // from each broker

	firstWait   = 200 * time.Millisecond
	longestWait = 30 * time.Second
	produceWait = 5 * time.Second
	commitWait  = 3 * time.Second
)

// errHopeless marks a record that can never be handled. Its text must not
// contain what the record contains.
var errHopeless = errors.New("record cannot be handled")

// Topic says how records of one topic are handled. Records with the same key are
// handled in order, others at the same time.
type Topic[T any] struct {
	Name  string
	Group string
	// Collect is how long to wait for more records with the same key, which are
	// then handled together. 0: each record alone.
	Collect time.Duration
	// Together gives Handle all records that were collected, of any keys but of one
	// partition. Otherwise it gets those of each key, one key after the other.
	Together bool
	// Decode checks a record. An error means that it can never be handled.
	Decode func(value []byte) (T, error)
	// Handle is repeated until it succeeds, or its error is hopeless.
	Handle func(ctx context.Context, events []T) error
}

// Consumer reads one topic. All Chat servers share its records.
type Consumer[T any] struct {
	topic  Topic[T]
	client *kgo.Client
	tel    *telemetry.Telemetry
	log    *slog.Logger
	lanes  int

	unfinished chan struct{} // one place for each record that is being handled

	mu         sync.Mutex
	partitions map[int32]*partition
}

// NewConsumer makes a consumer. It connects in the background, so the server
// also starts while Kafka is away. Run must be called, and closes the client.
// lanes is how many records with different keys are handled at the same time. more
// changes the client.
func NewConsumer[T any](brokers []string, instance string, lanes int, topic Topic[T], tel *telemetry.Telemetry, log *slog.Logger, more ...kgo.Opt) (*Consumer[T], error) {
	c := &Consumer[T]{topic: topic, tel: tel, log: log.With("topic", topic.Name), lanes: lanes,
		unfinished: make(chan struct{}, lanes*unfinishedPerLane), partitions: map[int32]*partition{}}
	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(instance),
		kgo.ConsumerGroup(topic.Group),
		kgo.ConsumeTopics(topic.Name),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxBytes(maxFetchBytes),
		kgo.AutoCommitMarks(),
		kgo.AutoCommitInterval(time.Second),
		kgo.OnPartitionsAssigned(func(ctx context.Context, _ *kgo.Client, added map[string][]int32) {
			c.mu.Lock()
			defer c.mu.Unlock()
			for _, id := range added[topic.Name] {
				c.partitions[id] = newPartition(ctx) // the client's context ends with the client
			}
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, client *kgo.Client, gone map[string][]int32) {
			c.drop(gone[topic.Name])
			if err := client.CommitMarkedOffsets(ctx); err != nil {
				c.log.WarnContext(ctx, "cannot commit; some records are handled twice", "err", err)
			}
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, gone map[string][]int32) { c.drop(gone[topic.Name]) }),
		kgo.RecordDeliveryTimeout(produceWait),
	}, more...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer: %w", err)
	}
	c.client = client
	return c, nil
}

// MissedSoon makes Kafka give the partitions of a server that was killed to the
// others after 10 seconds, as ZooKeeper does with its shards. Without it, their
// records wait for 45 seconds.
func MissedSoon() []kgo.Opt {
	return []kgo.Opt{kgo.SessionTimeout(10 * time.Second), kgo.HeartbeatInterval(3 * time.Second)}
}

// Close is only for a consumer whose Run was never called.
func (c *Consumer[T]) Close() { c.client.CloseAllowingRebalance() }

func (c *Consumer[T]) drop(ids []int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		if p := c.partitions[id]; p != nil {
			p.lost()
			delete(c.partitions, id)
		}
	}
}

// dropAll ends the work on all records. Finished ones can still be marked.
func (c *Consumer[T]) dropAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.partitions {
		p.lost()
	}
}

// delivery is a record on its way through a lane.
type delivery[T any] struct {
	ctx       context.Context // the record's trace; ends when its partition is lost
	partition *partition
	record    *kgo.Record
	finish    func(error)
	event     T
}

// Run handles records until ctx ends. Then it stops its lanes, commits what is
// finished and leaves the group.
func (c *Consumer[T]) Run(ctx context.Context) error {
	defer c.client.CloseAllowingRebalance()
	var wg sync.WaitGroup
	queues := make([]chan *delivery[T], c.lanes)
	for i := range queues {
		// Never full. All of them have places for lanes times lanes records, so a place
		// is only a pointer: with 256 lanes that is 8 MB for each topic, and not 48.
		queue := make(chan *delivery[T], cap(c.unfinished))
		queues[i] = queue
		wg.Go(func() { c.lane(queue) })
	}
	c.poll(ctx, queues)
	c.dropAll()
	for _, queue := range queues {
		close(queue)
	}
	wg.Wait() // fast, because every wait in the work has ended

	commit, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitWait)
	defer cancel()
	if err := c.client.CommitMarkedOffsets(commit); err != nil {
		c.log.WarnContext(ctx, "cannot commit; some records are handled twice", "err", err)
	}
	return nil
}

func (c *Consumer[T]) poll(ctx context.Context, queues []chan *delivery[T]) {
	for {
		fetches := c.client.PollRecords(ctx, maxPoll)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(_ string, partition int32, err error) {
			c.log.WarnContext(ctx, "cannot read records, trying again", "partition", partition, "err", err)
		})
		if fetches.Err() != nil && !clients.Sleep(ctx, firstWait) {
			return
		}
		for r := range fetches.RecordsAll() {
			select {
			case c.unfinished <- struct{}{}:
			case <-ctx.Done():
				return
			}
			p := c.begin(r)
			if p == nil { // the partition has moved; its new consumer reads the record
				<-c.unfinished
				continue
			}
			// The record counts as unfinished while it waits in the lane.
			traced, finish := c.tel.StartConsume(p.ctx, r)
			queues[laneOf(r.Key, c.lanes)] <- &delivery[T]{ctx: traced, partition: p, record: r, finish: finish}
		}
	}
}

func laneOf(key []byte, lanes int) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(key) // never fails
	return h.Sum32() % uint32(lanes)
}

func (c *Consumer[T]) begin(r *kgo.Record) *partition {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.partitions[r.Partition]
	if p != nil {
		p.start(r)
	}
	return p
}

func (c *Consumer[T]) lane(queue <-chan *delivery[T]) {
	for first := range queue {
		if c.topic.Collect == 0 {
			c.process([]delivery[T]{*first})
			continue
		}
		// Not the number of the partition: it can leave and come back while its records
		// wait here. Together with the old ones, whose context has ended, the new ones
		// would never be finished, and the offset would stand still.
		type group struct {
			partition *partition
			key       string
		}
		var order []group
		records := map[group][]delivery[T]{}
		add := func(d delivery[T]) {
			g := group{partition: d.partition}
			if !c.topic.Together {
				g.key = string(d.record.Key)
			}
			if records[g] == nil {
				order = append(order, g)
			}
			records[g] = append(records[g], d)
		}
		add(*first)
		clients.Sleep(first.ctx, c.topic.Collect)
	collect:
		for {
			select {
			case d, open := <-queue:
				if !open {
					break collect
				}
				add(*d)
			default:
				break collect
			}
		}
		if !c.topic.Together {
			for _, g := range order {
				c.process(records[g])
			}
			continue
		}
		var wg sync.WaitGroup
		for _, g := range order {
			wg.Go(func() { c.process(records[g]) })
		}
		wg.Wait() // the order of the records of one key
	}
}

// process handles records of one partition, all with the same key unless the topic
// has Together.
func (c *Consumer[T]) process(list []delivery[T]) {
	var good []delivery[T]
	for _, d := range list {
		var err error
		if d.event, err = c.topic.Decode(d.record.Value); err != nil {
			c.done(d, c.giveUp(d, fmt.Errorf("%w: %w", errHopeless, err)))
		} else {
			good = append(good, d)
		}
	}
	if len(good) == 0 {
		return
	}
	events := make([]T, len(good))
	for i, d := range good {
		events[i] = d.event
	}
	err := c.repeat(good[0], func(ctx context.Context) error { return c.topic.Handle(ctx, events) })
	for _, d := range good {
		result := err
		if errors.Is(err, errHopeless) {
			result = c.giveUp(d, err)
		}
		c.done(d, result)
	}
}

// repeat calls f until it succeeds or is hopeless, or the partition is lost:
// then it returns the context's error.
func (c *Consumer[T]) repeat(d delivery[T], f func(context.Context) error) error {
	for failed := 0; ; failed++ {
		if d.ctx.Err() != nil {
			return d.ctx.Err()
		}
		err := f(d.ctx)
		if err == nil || errors.Is(err, errHopeless) {
			return err
		}
		if d.ctx.Err() == nil && failed == 0 {
			c.log.WarnContext(d.ctx, "cannot handle a record, trying again",
				"partition", d.record.Partition, "offset", d.record.Offset, "err", err)
		}
		if !pause(d.ctx, failed) {
			return d.ctx.Err()
		}
	}
}

// pause waits longer after each failure.
func pause(ctx context.Context, failed int) bool {
	d := min(firstWait<<min(failed, 10), longestWait)
	return clients.Sleep(ctx, d/2+rand.N(d/2+1))
}

// done moves the offset over a finished record. err is the context's error if
// the record is not finished.
func (c *Consumer[T]) done(d delivery[T], err error) {
	<-c.unfinished
	d.finish(err)
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.partitions[d.record.Partition] != d.partition {
		return
	}
	if last := d.partition.finish(d.record); last != nil {
		c.client.MarkCommitRecords(last)
	}
}

// giveUp writes a record to the failed topic, however long that takes. Its only
// error is the context's.
func (c *Consumer[T]) giveUp(d delivery[T], reason error) error {
	r := d.record
	value, err := proto.Marshal(&commonv1.FailedRecord{
		Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Key: r.Key, Value: r.Value,
		Error: reason.Error(), Attempts: 1, FailedAtMs: time.Now().UnixMilli(),
	})
	if err != nil {
		return fmt.Errorf("encode the failed record: %w", err)
	}
	err = c.repeat(d, func(ctx context.Context) error {
		failed := &kgo.Record{Topic: topicFailed, Key: r.Key, Value: value}
		return produce(ctx, c.client, c.tel, failed)
	})
	if err != nil {
		return err
	}
	c.tel.RecordGivenUp(r.Topic)
	c.log.ErrorContext(d.ctx, "gave up a record", "partition", r.Partition, "offset", r.Offset, "err", reason)
	return nil
}

// Producer is the part of *kgo.Client that sends.
type Producer interface {
	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
}

// produce sends one record and waits until Kafka has it.
func produce(ctx context.Context, to Producer, tel *telemetry.Telemetry, r *kgo.Record) error {
	ctx, done := tel.StartProduce(ctx, r)
	result := make(chan error, 1)
	to.Produce(ctx, r, func(_ *kgo.Record, err error) { result <- err })
	err := <-result // the client gives up after produceWait
	done(err)
	if err != nil {
		return fmt.Errorf("write to %s: %w", r.Topic, err)
	}
	return nil
}
