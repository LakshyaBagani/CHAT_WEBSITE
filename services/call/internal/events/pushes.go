package events

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	pushTopic = "notify.calls"
	// pushWait is how long Kafka has: a late ring is useless.
	pushWait = 2 * time.Second
	// maxWaiting limits the memory for pushes while Kafka is away.
	maxWaiting = 1000
)

// Pushes sends commands to the Notification service.
type Pushes struct {
	client *kgo.Client
	tel    *telemetry.Telemetry
	now    func() time.Time
}

// NewPushes makes the producer. It does not connect yet.
func NewPushes(brokers []string, tel *telemetry.Telemetry, now func() time.Time) (*Pushes, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
		kgo.ProduceRequestTimeout(pushWait),
		kgo.RecordDeliveryTimeout(pushWait),
		kgo.MaxBufferedRecords(maxWaiting),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return &Pushes{client: client, tel: tel, now: now}, nil
}

// Close gives up what is not sent.
func (p *Pushes) Close() { p.client.Close() }

// Ring wakes phones. A repeat has the same event id.
func (p *Pushes) Ring(ctx context.Context, c call.Call, to []call.UserID) error {
	return p.send(ctx, c, to, "ring", c.RingUntil, func(m *notificationv1.PushCommand) {
		m.Command = &notificationv1.PushCommand_Ring{Ring: &notificationv1.RingPush{
			Chat: c.ChatFor(), CallId: c.ID.String(), CallerId: c.Caller.User.String(), Video: c.Video,
		}}
	})
}

// StopRing ends the ringing. It has no end time: a phone that rings must stop.
func (p *Pushes) StopRing(ctx context.Context, c call.Call, to []call.UserID, again bool) error {
	name := "stop_ring"
	if again {
		name = "stop_ring again"
	}
	return p.send(ctx, c, to, name, time.Time{}, func(m *notificationv1.PushCommand) {
		m.Command = &notificationv1.PushCommand_StopRing{StopRing: &notificationv1.StopRingPush{CallId: c.ID.String()}}
	})
}

// send waits until Kafka has all commands, or for pushWait. Commands for one
// user stay in order.
func (p *Pushes) send(ctx context.Context, c call.Call, to []call.UserID, name string, expires time.Time, fill func(*notificationv1.PushCommand)) error {
	ctx, cancel := context.WithTimeout(ctx, pushWait)
	defer cancel()
	results := make(chan error, len(to))
	for _, u := range to {
		m := &notificationv1.PushCommand{
			Meta: &commonv1.EventMeta{
				EventId:      uuid.NewSHA1(uuid.UUID(c.ID), []byte(name+" "+u.String())).String(),
				OccurredAtMs: p.now().UnixMilli(),
			},
			UserId: u.String(),
		}
		if !expires.IsZero() {
			m.ExpiresAtMs = expires.UnixMilli()
		}
		fill(m)
		value, err := proto.Marshal(m)
		if err != nil {
			return fmt.Errorf("%s: encode: %w", name, err)
		}
		r := &kgo.Record{Topic: pushTopic, Key: []byte(u.String()), Value: value}
		rctx, done := p.tel.StartProduce(ctx, r)
		p.client.TryProduce(rctx, r, func(_ *kgo.Record, err error) {
			done(err)
			results <- err
		})
	}
	var problems error
	for range to {
		select {
		case err := <-results:
			problems = errors.Join(problems, err)
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", name, errors.Join(problems, ctx.Err()))
		}
	}
	if problems != nil {
		return fmt.Errorf("%s: %w", name, problems)
	}
	return nil
}
