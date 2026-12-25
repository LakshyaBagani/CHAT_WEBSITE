// Package events reads the topics that this service needs.
package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	topicFailed = "failed.notification"

	// maxUnfinished is for all partitions of one consumer together, which is
	// stricter than the contract.
	maxUnfinished = 1000
	maxPoll       = 256
	maxFetchBytes = 4 << 20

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
	// Session is how long Kafka waits for a server that died before it gives its
	// records to another one.
	Session time.Duration
	// Decode checks a record. An error means that it can never be handled.
	Decode func(value []byte) (T, error)
	// Handle is repeated until it succeeds, or its error is hopeless.
	Handle func(ctx context.Context, event T) error
}

// Consumer reads one topic. All servers share its records.
type Consumer[T any] struct {
	topic  Topic[T]
	client *kgo.Client
	tel    *telemetry.Telemetry
	log    *slog.Logger

	unfinished chan struct{} // one place for each record that is being handled

	mu         sync.Mutex
	partitions map[int32]*partition
}

// NewConsumer makes a consumer. It connects in the background, so the server
// also starts while Kafka is away. Run must be called, and closes the client.
func NewConsumer[T any](brokers []string, instance string, topic Topic[T], tel *telemetry.Telemetry, log *slog.Logger) (*Consumer[T], error) {
	c := &Consumer[T]{topic: topic, tel: tel, log: log.With("topic", topic.Name),
		unfinished: make(chan struct{}, maxUnfinished), partitions: map[int32]*partition{}}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(instance),
		kgo.ConsumerGroup(topic.Group),
		kgo.SessionTimeout(topic.Session),
		kgo.HeartbeatInterval(topic.Session/4),
		kgo.ConsumeTopics(topic.Name),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxBytes(maxFetchBytes),
		kgo.MaxConcurrentFetches(1),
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
	)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer: %w", err)
	}
	c.client = client
	return c, nil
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
type delivery struct {
	ctx       context.Context // the record's trace; ends when its partition is lost
	partition *partition
	record    *kgo.Record
	finish    func(error)
}

// Run handles records until ctx ends. Then it ends the running work, commits
// what is finished and leaves the group.
func (c *Consumer[T]) Run(ctx context.Context) {
	defer c.client.CloseAllowingRebalance()
	l := newLanes()
	c.poll(ctx, l)
	c.dropAll()
	l.wait() // every wait in the work has ended; a push that has started is finished

	commit, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitWait)
	defer cancel()
	if err := c.client.CommitMarkedOffsets(commit); err != nil {
		c.log.WarnContext(ctx, "cannot commit; some records are handled twice", "err", err)
	}
}

func (c *Consumer[T]) poll(ctx context.Context, l *lanes) {
	for {
		fetches := c.client.PollRecords(ctx, maxPoll)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(_ string, partition int32, err error) {
			c.log.WarnContext(ctx, "cannot read records, trying again", "partition", partition, "err", err)
		})
		if fetches.Err() != nil && !sleep(ctx, firstWait) {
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
			d := delivery{ctx: traced, partition: p, record: r, finish: finish}
			l.add(string(r.Key), func() { c.done(d, c.process(d)) })
		}
	}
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

// process handles a record or gives it up. Its only error is the context's.
func (c *Consumer[T]) process(d delivery) error {
	event, err := c.topic.Decode(d.record.Value)
	if err != nil {
		return c.giveUp(d, fmt.Errorf("%w: %w", errHopeless, err), 1)
	}
	tries, err := c.repeat(d, func(ctx context.Context) error { return c.topic.Handle(ctx, event) })
	if errors.Is(err, errHopeless) {
		return c.giveUp(d, err, tries)
	}
	return err
}

// repeat calls f until it succeeds or is hopeless, or the partition is lost:
// then it returns the context's error.
func (c *Consumer[T]) repeat(d delivery, f func(context.Context) error) (tries int32, err error) {
	for tries = 1; ; tries++ {
		if d.ctx.Err() != nil {
			return tries, d.ctx.Err()
		}
		err := f(d.ctx)
		if err == nil || errors.Is(err, errHopeless) {
			return tries, err
		}
		if d.ctx.Err() == nil && tries == 1 {
			c.log.WarnContext(d.ctx, "cannot handle a record, trying again",
				"partition", d.record.Partition, "offset", d.record.Offset, "err", err)
		}
		wait := min(firstWait<<min(tries-1, 10), longestWait)
		sleep(d.ctx, wait/2+rand.N(wait/2+1))
	}
}

// done moves the offset over a finished record. err is the context's error if
// the record is not finished.
func (c *Consumer[T]) done(d delivery, err error) {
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
func (c *Consumer[T]) giveUp(d delivery, reason error, attempts int32) error {
	r := d.record
	value, err := proto.Marshal(&commonv1.FailedRecord{
		Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Key: r.Key, Value: r.Value,
		Error: reason.Error(), Attempts: attempts, FailedAtMs: time.Now().UnixMilli(),
	})
	if err != nil {
		return fmt.Errorf("encode the failed record: %w", err)
	}
	_, err = c.repeat(d, func(ctx context.Context) error {
		failed := &kgo.Record{Topic: topicFailed, Key: r.Key, Value: value}
		ctx, done := c.tel.StartProduce(ctx, failed)
		err := c.client.ProduceSync(ctx, failed).FirstErr()
		done(err)
		if err != nil {
			return fmt.Errorf("write to %s: %w", topicFailed, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	c.tel.RecordGivenUp(r.Topic)
	c.log.ErrorContext(d.ctx, "gave up a record", "partition", r.Partition, "offset", r.Offset, "err", reason)
	return nil
}

// sleep returns false when ctx ends.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
