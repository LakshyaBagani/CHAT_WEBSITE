package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	// TopicMediaEvents is read by the group GroupMediaEvents.
	TopicMediaEvents = "media.events"
	GroupMediaEvents = "user-media-events"
	topicFailed      = "failed.user"

	maxUnfinished = 1000
	keysAtOnce    = 16
	commitWithin  = 5 * time.Second
)

// Phones logs out the old phone once the new one has the chats.
type Phones interface {
	Arrive(ctx context.Context, u user.ID, phone user.DeviceID) error
}

// Consumer handles the events of Media. Its client must have automatic commits
// turned off.
type Consumer struct {
	client    *kgo.Client
	phones    Phones
	telemetry *telemetry.Telemetry
	log       *slog.Logger
	now       func() time.Time
}

// NewConsumer makes a consumer. Run starts it.
func NewConsumer(client *kgo.Client, phones Phones, t *telemetry.Telemetry, log *slog.Logger) *Consumer {
	return &Consumer{client: client, phones: phones, telemetry: t, log: log, now: time.Now}
}

// Run reads until ctx ends. Records can arrive twice; handling them twice does
// nothing.
func (c *Consumer) Run(ctx context.Context) {
	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, maxUnfinished)
		if ctx.Err() != nil {
			return
		}
		if err := fetches.Err0(); err != nil {
			c.log.ErrorContext(ctx, "read events", "err", err)
			sleep(ctx, time.Second)
			continue
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.log.ErrorContext(ctx, "read events", "topic", topic, "partition", partition, "err", err)
		})
		records := fetches.Records()
		if len(records) == 0 {
			continue
		}
		if err := c.handleAll(ctx, records); err != nil {
			return // stopped before all were finished: nothing is committed
		}
		commit, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitWithin)
		if err := c.client.CommitRecords(commit, records...); err != nil {
			c.log.WarnContext(ctx, "commit events", "err", err) // they come again
		}
		cancel()
	}
}

type delivery struct {
	ctx    context.Context // the record's trace; lives only inside handleAll
	record *kgo.Record
	finish func(error)
}

// handleAll finishes all records: those of one key in order, different keys in
// parallel. It fails only when ctx ends.
func (c *Consumer) handleAll(ctx context.Context, records []*kgo.Record) error {
	lanes := map[string][]delivery{}
	for _, r := range records {
		traced, finish := c.telemetry.StartConsume(ctx, r)
		lanes[string(r.Key)] = append(lanes[string(r.Key)], delivery{traced, r, finish})
	}
	var g errgroup.Group
	g.SetLimit(keysAtOnce)
	for _, lane := range lanes {
		g.Go(func() error {
			var stopped error
			for _, d := range lane {
				if stopped == nil {
					stopped = c.handle(d.ctx, d.record)
				}
				d.finish(stopped)
			}
			return stopped
		})
	}
	return g.Wait()
}

// permanentError marks a record that can never succeed.
type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }

// handle tries until the record is done or given up. It fails only when ctx ends.
func (c *Consumer) handle(ctx context.Context, r *kgo.Record) error {
	wait := firstWait
	for attempt := int32(1); ; attempt++ {
		err := c.apply(ctx, r)
		var permanent permanentError
		if errors.As(err, &permanent) {
			if err = c.giveUp(ctx, r, permanent, attempt); err == nil {
				return nil
			}
		}
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.log.WarnContext(ctx, "event is tried again", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "err", err)
		sleep(ctx, jitter(wait))
		wait = min(2*wait, longestGap)
	}
}

func (c *Consumer) apply(ctx context.Context, r *kgo.Record) error {
	var event mediav1.MediaEvent
	if err := proto.Unmarshal(r.Value, &event); err != nil {
		return permanentError{errors.New("not a media event")}
	}
	closed := event.GetTransferClosed()
	if closed == nil || closed.ToKind != commonv1.DeviceKind_DEVICE_KIND_PHONE {
		return nil // a website, or a kind of event that is newer than this code
	}
	u, err := user.ParseID[user.ID](event.UserId)
	if err != nil {
		return permanentError{fmt.Errorf("user_id: %w", err)}
	}
	phone, err := user.ParseID[user.DeviceID](closed.ToDeviceId)
	if err != nil {
		return permanentError{fmt.Errorf("to_device_id: %w", err)}
	}
	ctx = logging.With(ctx, slog.Any(logging.KeyUserID, u), slog.Any(logging.KeyDeviceID, phone))
	return c.phones.Arrive(ctx, u, phone)
}

// giveUp stores a record that cannot be handled where people will see it.
func (c *Consumer) giveUp(ctx context.Context, r *kgo.Record, reason error, attempts int32) error {
	value, err := proto.Marshal(&commonv1.FailedRecord{
		Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Key: r.Key, Value: r.Value,
		Error: reason.Error(), Attempts: attempts, FailedAtMs: c.now().UnixMilli(),
	})
	if err != nil {
		return fmt.Errorf("encode failed record: %w", err)
	}
	failed := &kgo.Record{Topic: topicFailed, Key: r.Key, Value: value}
	send, done := c.telemetry.StartProduce(ctx, failed)
	err = c.client.ProduceSync(send, failed).FirstErr()
	done(err)
	if err != nil {
		return fmt.Errorf("write to %s: %w", topicFailed, err)
	}
	c.telemetry.RecordGivenUp(r.Topic)
	c.log.ErrorContext(ctx, "event given up", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "err", reason)
	return nil
}
