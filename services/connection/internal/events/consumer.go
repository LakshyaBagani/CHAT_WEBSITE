// Package events reads user.events and closes the connections of devices and
// accounts that are gone.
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

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	topic       = "user.events"
	group       = "connection-user-events"
	failedTopic = "failed.connection"

	// Lanes and one fetch together hold less than the 1,000 unfinished records
	// that the contract allows for a partition.
	lanes    = 64
	laneSize = 8
	maxPoll  = 256

	firstWait   = 200 * time.Millisecond
	maxWait     = 30 * time.Second
	produceWait = 5 * time.Second
	commitWait  = 3 * time.Second
)

// errHopeless marks a record that can never be handled.
var errHopeless = errors.New("record cannot be handled")

// Closer ends connections on all servers: a *connection.Server.
type Closer interface {
	CloseEverywhere(ctx context.Context, u connection.UserID, device *connection.DeviceID, reason connection.CloseReason) error
}

// Consumer reads user.events in the consumer group that all Connection servers
// share. Events of one user are handled in order.
type Consumer struct {
	client *kgo.Client
	closer Closer
	tel    *telemetry.Telemetry
	log    *slog.Logger

	mu         sync.Mutex
	partitions map[int32]*partition
}

// NewConsumer makes a consumer. It connects in the background, so the server
// also starts while Kafka is away. Run must be called, and closes the client.
func NewConsumer(brokers []string, closer Closer, tel *telemetry.Telemetry, log *slog.Logger) (*Consumer, error) {
	c := &Consumer{closer: closer, tel: tel, log: log, partitions: map[int32]*partition{}}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AutoCommitMarks(),
		kgo.AutoCommitInterval(time.Second),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, added map[string][]int32) {
			c.mu.Lock()
			defer c.mu.Unlock()
			for _, id := range added[topic] {
				c.partitions[id] = newPartition()
			}
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, client *kgo.Client, gone map[string][]int32) {
			c.drop(gone[topic])
			if err := client.CommitMarkedOffsets(ctx); err != nil {
				log.WarnContext(ctx, "cannot commit; some events are handled twice", "err", err)
			}
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, gone map[string][]int32) { c.drop(gone[topic]) }),
		kgo.RecordDeliveryTimeout(produceWait),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	c.client = client
	return c, nil
}

// Close is only for a consumer whose Run was never called.
func (c *Consumer) Close() { c.client.CloseAllowingRebalance() }

func (c *Consumer) drop(ids []int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		if p := c.partitions[id]; p != nil {
			close(p.lost)
			delete(c.partitions, id)
		}
	}
}

// Run handles events until ctx ends. Then it stops its lanes, commits what is
// finished and leaves the group.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.client.CloseAllowingRebalance()

	var wg sync.WaitGroup
	queues := make([]chan func(), lanes)
	for i := range queues {
		queue := make(chan func(), laneSize)
		queues[i] = queue
		wg.Go(func() {
			for work := range queue {
				work()
			}
		})
	}
	c.poll(ctx, queues)
	for _, queue := range queues {
		close(queue)
	}
	wg.Wait() // fast, because every wait in the work also ends with ctx

	commit, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitWait)
	defer cancel()
	if err := c.client.CommitMarkedOffsets(commit); err != nil {
		c.log.WarnContext(ctx, "cannot commit; some events are handled twice", "err", err)
	}
	return nil
}

func (c *Consumer) poll(ctx context.Context, queues []chan func()) {
	for {
		fetches := c.client.PollRecords(ctx, maxPoll)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(_ string, partition int32, err error) {
			c.log.WarnContext(ctx, "cannot read events, trying again", "partition", partition, "err", err)
		})
		if fetches.Err() != nil && !wait(ctx, nil, firstWait) {
			return
		}
		for r := range fetches.RecordsAll() {
			p := c.begin(r)
			if p == nil {
				continue // the partition has moved; its new consumer reads the record
			}
			// The record counts as unfinished while it waits in the lane.
			rctx, finish := c.tel.StartConsume(ctx, r)
			work := func() { c.process(rctx, p, r, finish) }
			select {
			case queues[laneOf(r.Key)] <- work:
			case <-ctx.Done():
				finish(ctx.Err())
				return
			}
		}
	}
}

func laneOf(key []byte) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(key) // never fails
	return h.Sum32() % lanes
}

func (c *Consumer) begin(r *kgo.Record) *partition {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.partitions[r.Partition]
	if p != nil {
		p.start(r)
	}
	return p
}

// process repeats a record until it is handled or written to the failed topic.
func (c *Consumer) process(ctx context.Context, p *partition, r *kgo.Record, finish func(error)) {
	var givenUp error
	for failed := 0; ; {
		err := context.Cause(ctx)
		if err == nil {
			if givenUp == nil {
				err = c.handle(ctx, r.Value)
			}
			if givenUp != nil || errors.Is(err, errHopeless) {
				if givenUp == nil {
					givenUp = err
				}
				err = c.giveUp(ctx, r, givenUp, failed+1)
			}
		}
		if err == nil {
			break
		}
		if ctx.Err() == nil && failed == 0 {
			c.log.WarnContext(ctx, "cannot handle an event, trying again", "partition", r.Partition, "offset", r.Offset, "err", err)
		}
		failed++
		d := min(firstWait<<min(failed-1, 10), maxWait)
		if !wait(ctx, p.lost, d/2+rand.N(d/2+1)) {
			finish(context.Canceled)
			return
		}
	}
	finish(givenUp)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.partitions[r.Partition] != p {
		return
	}
	if last := p.finish(r); last != nil {
		c.client.MarkCommitRecords(last)
	}
}

// wait returns false when ctx ends or lost is closed.
func wait(ctx context.Context, lost <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-lost:
	case <-ctx.Done():
	}
	return false
}

func (c *Consumer) giveUp(ctx context.Context, r *kgo.Record, reason error, attempts int) error {
	value, err := proto.Marshal(&commonv1.FailedRecord{
		Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Key: r.Key, Value: r.Value,
		Error: reason.Error(), Attempts: int32(attempts), FailedAtMs: time.Now().UnixMilli(),
	})
	if err != nil {
		return fmt.Errorf("encode the failed record: %w", err)
	}
	failed := &kgo.Record{Topic: failedTopic, Key: r.Key, Value: value}
	ctx, done := c.tel.StartProduce(ctx, failed)
	err = c.client.ProduceSync(ctx, failed).FirstErr()
	done(err)
	if err != nil {
		return fmt.Errorf("write to %s: %w", failedTopic, err)
	}
	c.tel.RecordGivenUp(r.Topic)
	c.log.ErrorContext(ctx, "gave up an event", "partition", r.Partition, "offset", r.Offset, "err", reason)
	return nil
}

// handle closes what the event ends. Closing twice does nothing.
func (c *Consumer) handle(ctx context.Context, value []byte) error {
	var e userv1.UserEvent
	if err := proto.Unmarshal(value, &e); err != nil {
		return fmt.Errorf("%w: not a UserEvent", errHopeless)
	}
	var device string
	var reason connection.CloseReason
	switch change := e.GetChange().(type) {
	case *userv1.UserEvent_DeviceLoggedOut:
		device, reason = change.DeviceLoggedOut.GetDeviceId(), connection.LoggedOut
	case *userv1.UserEvent_DeviceRemoved:
		device, reason = change.DeviceRemoved.GetDeviceId(), connection.Removed
		if change.DeviceRemoved.GetReason() == userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_LOGOUT {
			reason = connection.LoggedOut // a website that logged out is also removed
		}
	case *userv1.UserEvent_UserDeleted:
		reason = connection.AccountDeleted
	default:
		return nil // does not end a connection
	}

	user, err := uuid.Parse(e.GetUserId())
	if err != nil {
		return fmt.Errorf("%w: user id is not a UUID", errHopeless)
	}
	if reason == connection.AccountDeleted {
		return c.closer.CloseEverywhere(ctx, connection.UserID(user), nil, reason)
	}
	id, err := uuid.Parse(device)
	if err != nil {
		return fmt.Errorf("%w: device id is not a UUID", errHopeless)
	}
	deviceID := connection.DeviceID(id)
	return c.closer.CloseEverywhere(ctx, connection.UserID(user), &deviceID, reason)
}
